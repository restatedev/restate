// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Requests about a schema, served by the leader of its home partition.
//!
//! All of them carry the [`SchemaKey`], which also routes them.

use super::*;

use crate::Version;
use crate::schema::SchemaKey;
use crate::schema::change::{RegisteredAt, SchemaChange, SchemaChangeError, SchemaChanged};
use crate::schema::rows::{DeploymentRow, ServiceRow, StoredDeployment};

/// Changes a schema, answered once the change is applied.
#[derive(Debug, Clone, bilrost::Message)]
pub struct ChangeSchemaRpcRequest {
    #[bilrost(tag(1))]
    pub header: PartitionProcessorRpcRequestHeader,
    #[bilrost(tag(2))]
    pub schema: SchemaKey,
    /// Only answer what the change would do to the schema as the leader knows it.
    #[bilrost(tag(3))]
    pub dry_run: bool,
    #[bilrost(tag(4))]
    pub change: SchemaChange,
}
bilrost_wire_codec!(ChangeSchemaRpcRequest);

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, bilrost::Oneof, bilrost::Message)]
pub enum ChangeSchemaRpcResponse {
    #[bilrost(empty)]
    Unknown,
    #[bilrost(tag(1))]
    Changed(SchemaChanged),
    #[bilrost(tag(2))]
    Rejected(SchemaChangeError),
    /// The partition doesn't store this schema.
    #[bilrost(tag(3), message)]
    NotEnabled,
}

impl From<Result<SchemaChanged, SchemaChangeError>> for ChangeSchemaRpcResponse {
    fn from(value: Result<SchemaChanged, SchemaChangeError>) -> Self {
        match value {
            Ok(changed) => Self::Changed(changed),
            Err(err) => Self::Rejected(err),
        }
    }
}

/// Gets what is needed to route new invocations: the services and their latest deployments.
#[derive(Debug, Clone, bilrost::Message)]
pub struct GetSchemaRpcRequest {
    #[bilrost(tag(1))]
    pub header: PartitionProcessorRpcRequestHeader,
    #[bilrost(tag(2))]
    pub schema: SchemaKey,
    /// Version of the schema that the caller already has. Leave it out if that copy lacks the JSON
    /// schemas and they are wanted now: the reply to a known version is only `NotModified`.
    #[bilrost(tag(3))]
    pub known_version: Option<Version>,
    /// Include the JSON schemas of the deployments, which can be large.
    #[bilrost(tag(4))]
    pub with_json_schemas: bool,
}
bilrost_wire_codec!(GetSchemaRpcRequest);

#[derive(Debug, Clone, bilrost::Oneof, bilrost::Message)]
pub enum GetSchemaRpcResponse {
    #[bilrost(empty)]
    Unknown,
    #[bilrost(tag(1))]
    Schema(LatestSchema),
    /// The caller's version is the current one.
    #[bilrost(tag(2), message)]
    NotModified,
    /// The partition doesn't store this schema.
    #[bilrost(tag(3), message)]
    NotEnabled,
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct LatestSchema {
    /// [`Version::INVALID`] if nothing was ever registered.
    #[bilrost(tag(1))]
    pub version: Version,
    /// The deployments that are the latest of at least one service.
    #[bilrost(tag(2), encoding(unpacked))]
    pub deployments: Vec<StoredDeployment>,
    /// The services that a deployment serves.
    #[bilrost(tag(3), encoding(unpacked))]
    pub services: Vec<LatestService>,
}

#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub struct LatestService {
    #[bilrost(tag(1))]
    pub name: String,
    #[bilrost(tag(2))]
    pub service: ServiceRow,
}

/// Gets one deployment, whether it's still the latest of a service or not.
#[derive(Debug, Clone, bilrost::Message)]
pub struct GetDeploymentRpcRequest {
    #[bilrost(tag(1))]
    pub header: PartitionProcessorRpcRequestHeader,
    #[bilrost(tag(2))]
    pub schema: SchemaKey,
    /// [`DeploymentRow::schema_version`] of the deployment as the caller already has it.
    /// Leave it out if that copy lacks the JSON schemas and they are wanted now: the reply to a
    /// known version is only `NotModified`.
    #[bilrost(tag(3))]
    pub known_version: Option<Version>,
    #[bilrost(oneof(4-7))]
    pub deployment: Option<DeploymentSelector>,
    /// Include the JSON schemas of the deployment, which can be large.
    #[bilrost(tag(8))]
    pub with_json_schemas: bool,
}
bilrost_wire_codec!(GetDeploymentRpcRequest);

#[derive(Debug, Clone, bilrost::Oneof)]
pub enum DeploymentSelector {
    #[bilrost(tag(4))]
    Id(DeploymentId),
    /// The version id that the user gave the deployment.
    #[bilrost(tag(5))]
    VersionId(String),
    /// The latest deployment of this service.
    #[bilrost(tag(6))]
    LatestOf(String),
    /// The deployment that registering there again would find.
    #[bilrost(tag(7))]
    RegisteredAt(RegisteredAt),
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, bilrost::Oneof, bilrost::Message)]
pub enum GetDeploymentRpcResponse {
    #[bilrost(empty)]
    Unknown,
    #[bilrost(tag(1))]
    Deployment(StoredDeployment),
    /// The caller's version of the deployment is the current one.
    #[bilrost(tag(2), message)]
    NotModified,
    #[bilrost(tag(3), message)]
    NotFound,
    /// The partition doesn't store this schema.
    #[bilrost(tag(4), message)]
    NotEnabled,
}

/// Lists all deployments of a schema.
#[derive(Debug, Clone, bilrost::Message)]
pub struct ListDeploymentsRpcRequest {
    #[bilrost(tag(1))]
    pub header: PartitionProcessorRpcRequestHeader,
    #[bilrost(tag(2))]
    pub schema: SchemaKey,
}
bilrost_wire_codec!(ListDeploymentsRpcRequest);

#[derive(Debug, Clone, bilrost::Oneof, bilrost::Message)]
pub enum ListDeploymentsRpcResponse {
    #[bilrost(empty)]
    Unknown,
    #[bilrost(tag(1))]
    Deployments(AllDeployments),
    /// The partition doesn't store this schema.
    #[bilrost(tag(2), message)]
    NotEnabled,
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct AllDeployments {
    /// Version of the schema.
    #[bilrost(tag(1))]
    pub version: Version,
    /// By deployment id.
    #[bilrost(tag(2), encoding(unpacked))]
    pub deployments: Vec<DeploymentRow>,
}
