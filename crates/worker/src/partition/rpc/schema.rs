// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Requests about the schemas whose home is this partition.

use std::collections::BTreeSet;

use restate_storage_api::Storage;
use restate_storage_api::fsm_table::ReadFsmTable;
use restate_storage_api::schema_table::ReadSchemaTable;
use restate_types::identifiers::WithPartitionKey;
use restate_types::logs::BodyWithKeys;
use restate_types::net::partition_processor::{
    AllDeployments, ChangeSchemaRpcRequest, ChangeSchemaRpcResponse, DeploymentSelector,
    GetDeploymentRpcRequest, GetDeploymentRpcResponse, GetSchemaRpcRequest, GetSchemaRpcResponse,
    LatestSchema, LatestService, ListDeploymentsRpcRequest, ListDeploymentsRpcResponse,
};
use restate_types::schema::SchemaKey;
use restate_types::{ServiceName, Version};
use restate_wal_protocol::schema::ChangeSchemaCommand;

use super::*;
use crate::partition::schema_change::{
    ApplySchemaChangeError, add_json_schemas, apply_schema_change, fill_in_deployment,
    find_registered, stored_deployment,
};

type Result<T, E = PartitionProcessorRpcError> = std::result::Result<T, E>;

impl<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable> RpcContext<'_, TSchemas, TStorage> {
    /// Whether this partition serves `schema`. Fails on a follower, which may lag behind.
    async fn serves_schema(&mut self, schema: &SchemaKey) -> Result<bool> {
        if !self.is_leader {
            return Err(PartitionProcessorRpcError::NotLeader(self.partition_id));
        }
        // todo: serve other schemas once they can be created
        Ok(*schema == SchemaKey::default()
            && self
                .storage
                .get_state_machine_features()
                .await
                .map_err(internal)?
                .schema_table)
    }

    async fn schema_version(&mut self, schema: &SchemaKey) -> Result<Version> {
        Ok(self
            .storage
            .get_schema_head(schema)
            .await
            .map_err(internal)?
            .map_or(Version::INVALID, |head| head.version))
    }
}

fn internal(err: impl ToString) -> PartitionProcessorRpcError {
    PartitionProcessorRpcError::Internal(err.to_string())
}

impl<TSchemas, TStorage: Storage + ReadFsmTable + ReadSchemaTable>
    RpcHandler<ChangeSchemaRpcRequest> for RpcContext<'_, TSchemas, TStorage>
{
    async fn handle(
        mut self,
        ChangeSchemaRpcRequest {
            header: PartitionProcessorRpcRequestHeader { request_id, .. },
            schema,
            dry_run,
            change,
        }: ChangeSchemaRpcRequest,
    ) -> Decision<ChangeSchemaRpcResponse> {
        match self.serves_schema(&schema).await {
            Ok(true) => {}
            Ok(false) => return Decision::Reply(Ok(ChangeSchemaRpcResponse::NotEnabled)),
            Err(err) => return Decision::Reply(Err(err)),
        }

        // Try the change without committing it, to keep one that can't succeed out of the log.
        // Only applying it decides: changes ahead of it in the log aren't applied yet.
        let tried = {
            let mut txn = self.storage.transaction();
            let mut tried = apply_schema_change(&mut txn, &schema, change.clone()).await;
            if dry_run
                && let Ok(changed) = &mut tried
                && let Err(err) = fill_in_deployment(&mut txn, &schema, changed).await
            {
                tried = Err(err.into());
            }
            tried
        };
        match tried {
            Err(ApplySchemaChangeError::Storage(err)) => Decision::Reply(Err(internal(err))),
            Err(ApplySchemaChangeError::Rejected(err)) => Decision::Reply(Ok(Err(err).into())),
            Ok(changed) if dry_run => Decision::Reply(Ok(Ok(changed).into())),
            Ok(_) => {
                let keys = Keys::Single(schema.partition_key());
                Decision::Propose(RpcProposal::new(
                    BodyWithKeys::new(
                        ChangeSchemaCommand {
                            schema,
                            request_id: Some(request_id),
                            change,
                        },
                        keys,
                    ),
                    ReplyOn::Apply { request_id },
                ))
            }
        }
    }
}

impl<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable> RpcHandler<GetSchemaRpcRequest>
    for RpcContext<'_, TSchemas, TStorage>
{
    async fn handle(self, request: GetSchemaRpcRequest) -> Decision<GetSchemaRpcResponse> {
        Decision::Reply(get_schema(self, request).await)
    }
}

async fn get_schema<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable>(
    mut context: RpcContext<'_, TSchemas, TStorage>,
    GetSchemaRpcRequest {
        header: _,
        schema,
        known_version,
        with_json_schemas,
    }: GetSchemaRpcRequest,
) -> Result<GetSchemaRpcResponse> {
    if !context.serves_schema(&schema).await? {
        return Ok(GetSchemaRpcResponse::NotEnabled);
    }
    let version = context.schema_version(&schema).await?;
    if known_version == Some(version) {
        return Ok(GetSchemaRpcResponse::NotModified);
    }

    let storage = context.storage;
    let services: Vec<_> = storage
        .list_services(&schema)
        .await
        .map_err(internal)?
        .into_iter()
        .filter(|(_, service)| service.latest_deployment.is_some())
        .map(|(name, service)| LatestService {
            name: name.as_str().to_owned(),
            service,
        })
        .collect();
    let latest: BTreeSet<_> = services
        .iter()
        .filter_map(|latest| latest.service.latest_deployment)
        .collect();
    let mut deployments = Vec::with_capacity(latest.len());
    for id in latest {
        deployments.push(
            stored_deployment(storage, &schema, &id, with_json_schemas)
                .await
                .map_err(internal)?
                .ok_or_else(|| internal(format!("latest deployment {id} is missing")))?,
        );
    }
    Ok(GetSchemaRpcResponse::Schema(LatestSchema {
        version,
        deployments,
        services,
    }))
}

impl<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable> RpcHandler<GetDeploymentRpcRequest>
    for RpcContext<'_, TSchemas, TStorage>
{
    async fn handle(self, request: GetDeploymentRpcRequest) -> Decision<GetDeploymentRpcResponse> {
        Decision::Reply(get_deployment(self, request).await)
    }
}

async fn get_deployment<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable>(
    mut context: RpcContext<'_, TSchemas, TStorage>,
    GetDeploymentRpcRequest {
        header: _,
        schema,
        known_version,
        deployment,
        with_json_schemas,
    }: GetDeploymentRpcRequest,
) -> Result<GetDeploymentRpcResponse> {
    if !context.serves_schema(&schema).await? {
        return Ok(GetDeploymentRpcResponse::NotEnabled);
    }
    let storage = context.storage;
    let id = match deployment {
        Some(DeploymentSelector::Id(id)) => Some(id),
        Some(DeploymentSelector::VersionId(version_id)) => storage
            .find_deployment_by_version_id(&schema, &version_id)
            .await
            .map_err(internal)?,
        // No stored service has an empty name, and its key can't be built
        Some(DeploymentSelector::LatestOf(service_name)) if service_name.is_empty() => None,
        Some(DeploymentSelector::LatestOf(service_name)) => storage
            .get_service(&schema, &ServiceName::new(&service_name))
            .await
            .map_err(internal)?
            .and_then(|service| service.latest_deployment),
        Some(DeploymentSelector::RegisteredAt(at)) => find_registered(storage, &schema, &at)
            .await
            .map_err(internal)?
            .map(|deployment| deployment.id()),
        None => return Err(internal("the request selects no deployment")),
    };
    let deployment = match id {
        Some(id) => storage
            .get_deployment(&schema, &id)
            .await
            .map_err(internal)?,
        None => None,
    };
    let Some(deployment) = deployment else {
        return Ok(GetDeploymentRpcResponse::NotFound);
    };
    // Before reading the JSON schemas, which can be large
    if known_version == Some(deployment.schema_version) {
        return Ok(GetDeploymentRpcResponse::NotModified);
    }
    add_json_schemas(storage, &schema, deployment, with_json_schemas)
        .await
        .map(GetDeploymentRpcResponse::Deployment)
        .map_err(internal)
}

impl<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable> RpcHandler<ListDeploymentsRpcRequest>
    for RpcContext<'_, TSchemas, TStorage>
{
    async fn handle(
        self,
        request: ListDeploymentsRpcRequest,
    ) -> Decision<ListDeploymentsRpcResponse> {
        Decision::Reply(list_deployments(self, request).await)
    }
}

async fn list_deployments<TSchemas, TStorage: ReadFsmTable + ReadSchemaTable>(
    mut context: RpcContext<'_, TSchemas, TStorage>,
    ListDeploymentsRpcRequest { header: _, schema }: ListDeploymentsRpcRequest,
) -> Result<ListDeploymentsRpcResponse> {
    if !context.serves_schema(&schema).await? {
        return Ok(ListDeploymentsRpcResponse::NotEnabled);
    }
    Ok(ListDeploymentsRpcResponse::Deployments(AllDeployments {
        version: context.schema_version(&schema).await?,
        deployments: context
            .storage
            .list_deployments(&schema)
            .await
            .map_err(internal)?,
    }))
}

#[cfg(test)]
mod tests {
    use restate_partition_store::{PartitionStore, PartitionStoreManager};
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::WriteFsmTable;
    use restate_types::identifiers::DeploymentId;
    use restate_types::partitions::{Partition, PersistedFeatures};
    use restate_types::schema::change::{
        RegisterDeployment, RoutingHeaders, SchemaChange, SchemaChangeError, SchemaChangeOutcome,
    };
    use restate_types::schema::rows::{DeploymentJsonSchemasRow, DeploymentRow, StoredDeployment};
    use restate_types::sharding::KeyRange;

    use super::*;

    fn header() -> PartitionProcessorRpcRequestHeader {
        PartitionProcessorRpcRequestHeader::new(Default::default())
    }

    fn register(id: u64, service: &str, version_id: &str) -> SchemaChange {
        SchemaChange::RegisterDeployment(RegisterDeployment {
            deployment: DeploymentRow::mock(
                DeploymentId::from_parts(id, 0),
                &format!("http://localhost:{id}"),
                Some(version_id),
                &[(service, 0)],
            ),
            json_schemas: DeploymentJsonSchemasRow::default(),
            overwrite: false,
            allow_breaking_changes: false,
            latest: true,
            routing_headers: RoutingHeaders::default(),
        })
    }

    async fn change(
        store: &mut PartitionStore,
        change: SchemaChange,
        dry_run: bool,
    ) -> Decision<ChangeSchemaRpcResponse> {
        RpcContext::new(true, PartitionId::MIN, &(), store)
            .handle(ChangeSchemaRpcRequest {
                header: header(),
                schema: SchemaKey::default(),
                dry_run,
                change,
            })
            .await
    }

    /// Proposes the change and applies it.
    async fn propose(store: &mut PartitionStore, schema_change: SchemaChange) {
        let (_, command, _) = change(store, schema_change, false)
            .await
            .extract_as_rpc_proposal::<restate_wal_protocol::v2::commands::ChangeSchemaCommand>(
        );
        let mut txn = store.transaction();
        apply_schema_change(&mut txn, &command.schema, command.change)
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }

    async fn schema(
        store: &mut PartitionStore,
        known_version: Option<Version>,
    ) -> GetSchemaRpcResponse {
        let request = GetSchemaRpcRequest {
            header: header(),
            schema: SchemaKey::default(),
            known_version,
            with_json_schemas: false,
        };
        get_schema(RpcContext::new(true, PartitionId::MIN, &(), store), request)
            .await
            .unwrap()
    }

    async fn deployment(
        store: &mut PartitionStore,
        deployment: DeploymentSelector,
        known_version: Option<Version>,
    ) -> GetDeploymentRpcResponse {
        let request = GetDeploymentRpcRequest {
            header: header(),
            schema: SchemaKey::default(),
            known_version,
            deployment: Some(deployment),
            with_json_schemas: false,
        };
        get_deployment(RpcContext::new(true, PartitionId::MIN, &(), store), request)
            .await
            .unwrap()
    }

    #[restate_core::test]
    async fn change_and_read_schema() {
        RocksDbManager::init();
        let mut store = PartitionStoreManager::create(true)
            .await
            .unwrap()
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();
        let store = &mut store;

        // Not before the partition enabled the feature, and only on the leader
        assert!(matches!(
            change(store, register(1, "Greeter", "v1"), false).await,
            Decision::Reply(Ok(ChangeSchemaRpcResponse::NotEnabled))
        ));
        let mut txn = store.transaction();
        txn.put_state_machine_features(&PersistedFeatures {
            schema_table: true,
            ..Default::default()
        })
        .unwrap();
        txn.commit().await.unwrap();
        assert!(matches!(
            RpcContext::new(false, PartitionId::MIN, &(), store)
                .serves_schema(&SchemaKey::default())
                .await,
            Err(PartitionProcessorRpcError::NotLeader(_))
        ));

        // A dry run tells the outcome and changes nothing
        let Decision::Reply(Ok(ChangeSchemaRpcResponse::Changed(changed))) =
            change(store, register(1, "Greeter", "v1"), true).await
        else {
            panic!("expected the outcome");
        };
        assert_eq!(
            changed.outcome,
            SchemaChangeOutcome::Registered(DeploymentId::from_parts(1, 0))
        );
        let planned = changed.deployment.unwrap().deployment;
        assert_eq!(planned.service_revision("Greeter"), Some(1));
        assert!(matches!(
            schema(store, Some(Version::INVALID)).await,
            GetSchemaRpcResponse::NotModified
        ));

        propose(store, register(1, "Greeter", "v1")).await;
        propose(store, register(2, "Greeter", "v2")).await;
        assert!(matches!(
            change(store, register(3, "Greeter", "v2"), false).await,
            Decision::Reply(Ok(ChangeSchemaRpcResponse::Rejected(
                SchemaChangeError::VersionIdInUse { .. }
            )))
        ));

        // The schema has only the latest deployment, the older one is found on its own
        let GetSchemaRpcResponse::Schema(latest) = schema(store, Some(Version::MIN)).await else {
            panic!("expected the schema");
        };
        assert_eq!(latest.version, Version::from(2));
        assert_eq!(latest.services.len(), 1);
        assert_eq!(latest.services[0].service.highest_revision, 2);
        assert_eq!(latest.deployments.len(), 1);
        assert_eq!(latest.deployments[0].deployment.version_id(), Some("v2"));
        assert!(matches!(
            schema(store, Some(latest.version)).await,
            GetSchemaRpcResponse::NotModified
        ));

        let version_id = |id: &str| DeploymentSelector::VersionId(id.to_owned());
        let latest_of = |service: &str| DeploymentSelector::LatestOf(service.to_owned());
        let registered_at = |at: DeploymentRow| {
            DeploymentSelector::RegisteredAt(at.registered_at(RoutingHeaders::default()).unwrap())
        };
        for (selector, id) in [
            (version_id("v1"), 1),
            (registered_at(planned), 1),
            (latest_of("Greeter"), 2),
        ] {
            let GetDeploymentRpcResponse::Deployment(StoredDeployment {
                deployment: row, ..
            }) = deployment(store, selector.clone(), None).await
            else {
                panic!("expected the deployment");
            };
            assert_eq!(row.id(), DeploymentId::from_parts(id, 0));
            assert!(matches!(
                deployment(store, selector, Some(row.schema_version)).await,
                GetDeploymentRpcResponse::NotModified
            ));
        }
        let elsewhere = DeploymentRow::mock(
            DeploymentId::from_parts(3, 0),
            "http://localhost:3",
            None,
            &[],
        );
        for selector in [
            version_id("v3"),
            latest_of("Counter"),
            latest_of(""),
            registered_at(elsewhere),
        ] {
            assert!(matches!(
                deployment(store, selector, None).await,
                GetDeploymentRpcResponse::NotFound
            ));
        }
    }
}
