// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The deployments and services of the schemas whose home is this partition.
//!
//! Every row belongs to a [`SchemaKey`], which also determines the home partition. The indexes, from
//! version id, endpoint and service revision to deployment, are kept up to date by the writes of the
//! deployments.

use std::future::Future;

use restate_types::ServiceName;
use restate_types::identifiers::{DeploymentId, ServiceRevision};
use restate_types::schema::SchemaKey;
use restate_types::schema::rows::{
    DeploymentEndpoint, DeploymentJsonSchemasRow, DeploymentRow, SchemaHeadRow, ServiceRow,
};

use crate::Result;

pub trait ReadSchemaTable {
    /// `None` if this schema was never written.
    fn get_schema_head(
        &mut self,
        schema: &SchemaKey,
    ) -> impl Future<Output = Result<Option<SchemaHeadRow>>> + Send;

    fn get_deployment(
        &mut self,
        schema: &SchemaKey,
        id: &DeploymentId,
    ) -> impl Future<Output = Result<Option<DeploymentRow>>> + Send;

    /// `None` if the deployment doesn't exist or none of its handlers has a JSON schema.
    fn get_deployment_json_schemas(
        &mut self,
        schema: &SchemaKey,
        id: &DeploymentId,
    ) -> impl Future<Output = Result<Option<DeploymentJsonSchemasRow>>> + Send;

    /// All deployments of the schema, by deployment id.
    fn list_deployments(
        &mut self,
        schema: &SchemaKey,
    ) -> impl Future<Output = Result<Vec<DeploymentRow>>> + Send;

    fn find_deployment_by_version_id(
        &mut self,
        schema: &SchemaKey,
        version_id: &str,
    ) -> impl Future<Output = Result<Option<DeploymentId>>> + Send;

    /// The deployments at this endpoint, by deployment id. There can be several, that differ in
    /// their routing headers.
    fn find_deployments_by_endpoint(
        &mut self,
        schema: &SchemaKey,
        endpoint: &DeploymentEndpoint,
    ) -> impl Future<Output = Result<Vec<DeploymentId>>> + Send;

    /// The highest revision of the service that a deployment still serves, with that deployment.
    fn find_highest_service_revision(
        &mut self,
        schema: &SchemaKey,
        service_name: &ServiceName,
    ) -> impl Future<Output = Result<Option<(ServiceRevision, DeploymentId)>>> + Send;

    fn get_service(
        &mut self,
        schema: &SchemaKey,
        service_name: &ServiceName,
    ) -> impl Future<Output = Result<Option<ServiceRow>>> + Send;

    /// All services of the schema, including the deleted ones, in no particular order.
    fn list_services(
        &mut self,
        schema: &SchemaKey,
    ) -> impl Future<Output = Result<Vec<(ServiceName, ServiceRow)>>> + Send;
}

pub trait WriteSchemaTable {
    fn put_schema_head(&mut self, schema: &SchemaKey, head: &SchemaHeadRow) -> Result<()>;

    /// Writes a deployment and its index entries. `previous` is the stored row that this one
    /// replaces, read in the same transaction; `None` for a new deployment.
    ///
    /// The version id must be free: a deployment that held it must be changed or deleted first.
    fn put_deployment(
        &mut self,
        schema: &SchemaKey,
        previous: Option<&DeploymentRow>,
        deployment: &DeploymentRow,
    ) -> Result<()>;

    /// Replaces the JSON schemas of a deployment. Empty ones remove the row.
    fn put_deployment_json_schemas(
        &mut self,
        schema: &SchemaKey,
        id: &DeploymentId,
        json_schemas: &DeploymentJsonSchemasRow,
    ) -> Result<()>;

    /// Deletes a deployment, its JSON schemas and its index entries. `deployment` is the stored row,
    /// read in the same transaction. The rows of its services are left to the caller.
    fn delete_deployment(&mut self, schema: &SchemaKey, deployment: &DeploymentRow) -> Result<()>;

    fn put_service(
        &mut self,
        schema: &SchemaKey,
        service_name: &ServiceName,
        service: &ServiceRow,
    ) -> Result<()>;
}
