// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The typed requests about a schema. They have no legacy form.

use crate::Version;
use crate::identifiers::{PartitionKey, WithPartitionKey};
use crate::net::partition_processor::{
    ChangeSchemaRpcRequest, ChangeSchemaRpcResponse, DeploymentSelector, GetDeploymentRpcRequest,
    GetDeploymentRpcResponse, GetSchemaRpcRequest, GetSchemaRpcResponse, ListDeploymentsRpcRequest,
    ListDeploymentsRpcResponse, PartitionProcessorRpcRequestHeader,
};
use crate::schema::SchemaKey;
use crate::schema::change::SchemaChange;

use super::client::PartitionProcessorRpc;

macro_rules! schema_request {
    ($request:ident { $($field:ident),* } => $wire:ident => $response:ty) => {
        impl WithPartitionKey for $request {
            fn partition_key(&self) -> PartitionKey {
                self.schema.partition_key()
            }
        }

        impl PartitionProcessorRpc for $request {
            type Response = $response;
            type Wire = $wire;

            fn into_wire(self, header: PartitionProcessorRpcRequestHeader) -> Self::Wire {
                let Self { schema, $($field),* } = self;
                $wire { header, schema, $($field: $field.into()),* }
            }
        }
    };
}

/// Changes the schema, answered once the change is applied.
#[derive(Debug, Clone)]
pub struct ChangeSchema {
    pub schema: SchemaKey,
    pub change: SchemaChange,
    /// Only answer what the change would do.
    pub dry_run: bool,
}
schema_request!(ChangeSchema { change, dry_run } => ChangeSchemaRpcRequest => ChangeSchemaRpcResponse);

/// Gets the services of the schema and their latest deployments.
#[derive(Debug, Clone)]
pub struct GetSchema {
    pub schema: SchemaKey,
    /// Version of the schema that the caller already has, with the JSON schemas if it wants them.
    pub known_version: Option<Version>,
    /// Include the handlers' JSON schemas.
    pub with_json_schemas: bool,
}
schema_request!(GetSchema { known_version, with_json_schemas } => GetSchemaRpcRequest => GetSchemaRpcResponse);

/// Gets one deployment of the schema.
#[derive(Debug, Clone)]
pub struct GetDeployment {
    pub schema: SchemaKey,
    pub deployment: DeploymentSelector,
    /// Version of the deployment that the caller already has, with the JSON schemas if it wants
    /// them.
    pub known_version: Option<Version>,
    /// Include the handlers' JSON schemas.
    pub with_json_schemas: bool,
}
schema_request!(GetDeployment { deployment, known_version, with_json_schemas } => GetDeploymentRpcRequest => GetDeploymentRpcResponse);

/// Lists all deployments of the schema.
#[derive(Debug, Clone)]
pub struct ListDeployments {
    pub schema: SchemaKey,
}
schema_request!(ListDeployments {} => ListDeploymentsRpcRequest => ListDeploymentsRpcResponse);
