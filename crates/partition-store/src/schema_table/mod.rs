// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Storage of the schemas whose home is this partition.
//!
//! Every key starts with the partition key derived from the [`SchemaKey`], then the schema key
//! itself, since different schemas can share a partition key. Strings are length-prefixed, so the
//! keys are **not ordered across all logical fields**. See the
//! [key encoding families](crate::keys#two-encoding-families).
//!
//! | Key kind | Rest of the key | Value |
//! | --- | --- | --- |
//! | [`SchemaHead`](KeyKind::SchemaHead) | | [`SchemaHeadRow`] |
//! | [`SchemaDeployment`](KeyKind::SchemaDeployment) | deployment id | [`DeploymentRow`] |
//! | [`SchemaDeploymentJsonSchemas`](KeyKind::SchemaDeploymentJsonSchemas) | deployment id | [`DeploymentJsonSchemasRow`] |
//! | [`SchemaService`](KeyKind::SchemaService) | service name | [`ServiceRow`] |
//! | [`SchemaVersionIdIndex`](KeyKind::SchemaVersionIdIndex) | version id | [`DeploymentRef`] |
//! | [`SchemaEndpointIndex`](KeyKind::SchemaEndpointIndex) | endpoint, deployment id | empty |
//! | [`SchemaServiceRevisionIndex`](KeyKind::SchemaServiceRevisionIndex) | service name, revision and deployment id (both highest first) | empty |
//!
//! The three indexes are written together with the deployment they are derived from, in every
//! version that writes deployments here, so they need no backfill.

use std::cmp::Reverse;

use bytes::{Buf, BufMut};

use restate_rocksdb::RocksDbReadPerfGuard;
use restate_storage_api::schema_table::{ReadSchemaTable, WriteSchemaTable};
use restate_storage_api::{Result, StorageError};
use restate_types::ServiceName;
use restate_types::identifiers::{DeploymentId, PartitionKey, ServiceRevision, WithPartitionKey};
use restate_types::schema::SchemaKey;
use restate_types::schema::rows::{
    DeploymentEndpoint, DeploymentJsonSchemasRow, DeploymentRow, SchemaHeadRow, ServiceRow,
};
use restate_util_string::ReString;

use crate::keys::{
    DecodeTableKey, EncodeTableKey, EncodeTableKeyPrefix, KeyDecode, KeyEncode, KeyKind,
    define_table_key,
};
use crate::scan::TableScan;
use crate::{
    PartitionStore, PartitionStoreTransaction, StorageAccess, TableKind, TableScanIterationDecision,
};

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaHead,
    SchemaHeadKey(partition_key: PartitionKey, schema: SchemaKey)
);

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaDeployment,
    SchemaDeploymentKey(
        partition_key: PartitionKey,
        schema: SchemaKey,
        deployment_id: DeploymentId,
    )
);

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaDeploymentJsonSchemas,
    SchemaDeploymentJsonSchemasKey(
        partition_key: PartitionKey,
        schema: SchemaKey,
        deployment_id: DeploymentId,
    )
);

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaService,
    SchemaServiceKey(partition_key: PartitionKey, schema: SchemaKey, service_name: ServiceName)
);

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaVersionIdIndex,
    SchemaVersionIdIndexKey(partition_key: PartitionKey, schema: SchemaKey, version_id: ReString)
);

define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaEndpointIndex,
    SchemaEndpointIndexKey(
        partition_key: PartitionKey,
        schema: SchemaKey,
        endpoint: ReString,
        deployment_id: DeploymentId,
    )
);

// The latest deployment of a service comes first. The deployment id only breaks ties: Restate servers
// before v1.8.2 could give two deployments the same revision of a service (#6065). `Schema` breaks
// them the same way.
define_table_key!(
    TableKind::Schema,
    KeyKind::SchemaServiceRevisionIndex,
    SchemaServiceRevisionIndexKey(
        partition_key: PartitionKey,
        schema: SchemaKey,
        service_name: ServiceName,
        revision: Reverse<ServiceRevision>,
        deployment_id: Reverse<DeploymentId>,
    )
);

/// Value of [`SchemaVersionIdIndexKey`].
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Message)]
pub struct DeploymentRef {
    #[bilrost(tag(1))]
    pub deployment_id: DeploymentId,
}

impl KeyEncode for SchemaKey {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // At most 36 bytes, see `SchemaKey::try_new`, so this is also a valid varint.
        target.put_u8(self.as_str().len() as u8);
        target.put_slice(self.as_str().as_bytes());
    }

    fn serialized_length(&self) -> usize {
        1 + self.as_str().len()
    }
}

impl KeyDecode for SchemaKey {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        let len = source
            .try_get_u8()
            .map_err(|_| StorageError::DataIntegrityError)?;
        let (name, rest) = source
            .split_at_checked(usize::from(len))
            .ok_or(StorageError::DataIntegrityError)?;
        *source = rest;
        let name = std::str::from_utf8(name).map_err(|_| StorageError::DataIntegrityError)?;
        SchemaKey::try_new(name).map_err(|err| StorageError::Generic(err.into()))
    }
}

impl KeyEncode for DeploymentId {
    fn encode<B: BufMut>(&self, target: &mut B) {
        self.to_bytes().encode(target);
    }

    fn serialized_length(&self) -> usize {
        size_of::<[u8; 16]>()
    }
}

impl KeyDecode for DeploymentId {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        <[u8; 16]>::decode(source).map(Self::from_bytes)
    }
}

/// Big-endian with all bits flipped, so that the highest revision sorts first.
impl KeyEncode for Reverse<ServiceRevision> {
    fn encode<B: BufMut>(&self, target: &mut B) {
        (!self.0).encode(target);
    }

    fn serialized_length(&self) -> usize {
        size_of::<ServiceRevision>()
    }
}

impl KeyDecode for Reverse<ServiceRevision> {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        ServiceRevision::decode(source).map(|flipped| Self(!flipped))
    }
}

/// All bits flipped, so that the highest id sorts first.
impl KeyEncode for Reverse<DeploymentId> {
    fn encode<B: BufMut>(&self, target: &mut B) {
        self.0.to_bytes().map(|byte| !byte).encode(target);
    }

    fn serialized_length(&self) -> usize {
        self.0.serialized_length()
    }
}

impl KeyDecode for Reverse<DeploymentId> {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        <[u8; 16]>::decode(source)
            .map(|flipped| Self(DeploymentId::from_bytes(flipped.map(|byte| !byte))))
    }
}

fn decode_deployment(value: &[u8]) -> Result<DeploymentRow> {
    let row = decode_row::<DeploymentRow>(value)?;
    row.verify()
        .map_err(|err| StorageError::Conversion(err.into()))?;
    Ok(row)
}

fn decode_row<V: bilrost::OwnedMessage>(value: &[u8]) -> Result<V> {
    V::decode(value).map_err(StorageError::BilrostDecode)
}

fn get_row<S: StorageAccess, V>(
    storage: &mut S,
    key: impl EncodeTableKey,
    decode: impl FnOnce(&[u8]) -> Result<V>,
) -> Result<Option<V>> {
    let _x = RocksDbReadPerfGuard::new("get-schema-row");
    storage.get_kv_raw(key, |_, value| value.map(decode).transpose())
}

fn scan_rows<S: StorageAccess, R>(
    storage: &S,
    prefix: impl EncodeTableKeyPrefix,
    mut decode: impl FnMut(&[u8], &[u8]) -> Result<R>,
) -> Result<Vec<R>> {
    let _x = RocksDbReadPerfGuard::new("scan-schema-rows");
    storage
        .for_each_key_value_in_place(TableScan::Prefix(prefix), |key, value| {
            TableScanIterationDecision::Emit(decode(key, value))
        })?
        .into_iter()
        .collect()
}

fn find_highest_service_revision<S: StorageAccess>(
    storage: &mut S,
    schema: &SchemaKey,
    service_name: &ServiceName,
) -> Result<Option<(ServiceRevision, DeploymentId)>> {
    let _x = RocksDbReadPerfGuard::new("find-highest-service-revision");
    let partition_key = schema.partition_key();
    let prefix = SchemaServiceRevisionIndexKeyRef::builder()
        .partition_key(&partition_key)
        .schema(schema)
        .service_name(service_name);
    // The latest deployment comes first
    storage.get_first_blocking(TableScan::Prefix(prefix), |entry| {
        entry
            .map(|(mut key, _)| {
                let key = SchemaServiceRevisionIndexKey::deserialize_from(&mut key)?;
                Ok((key.revision.0, key.deployment_id.0))
            })
            .transpose()
    })
}

macro_rules! impl_read_schema_table {
    ($storage:ty) => {
        impl ReadSchemaTable for $storage {
            async fn get_schema_head(
                &mut self,
                schema: &SchemaKey,
            ) -> Result<Option<SchemaHeadRow>> {
                self.assert_partition_key(schema)?;
                let key = SchemaHeadKey {
                    partition_key: schema.partition_key(),
                    schema: schema.clone(),
                };
                get_row(self, key, decode_row)
            }

            async fn get_deployment(
                &mut self,
                schema: &SchemaKey,
                id: &DeploymentId,
            ) -> Result<Option<DeploymentRow>> {
                self.assert_partition_key(schema)?;
                let key = SchemaDeploymentKey {
                    partition_key: schema.partition_key(),
                    schema: schema.clone(),
                    deployment_id: *id,
                };
                get_row(self, key, decode_deployment)
            }

            async fn get_deployment_json_schemas(
                &mut self,
                schema: &SchemaKey,
                id: &DeploymentId,
            ) -> Result<Option<DeploymentJsonSchemasRow>> {
                self.assert_partition_key(schema)?;
                let key = SchemaDeploymentJsonSchemasKey {
                    partition_key: schema.partition_key(),
                    schema: schema.clone(),
                    deployment_id: *id,
                };
                get_row(self, key, decode_row)
            }

            async fn list_deployments(&mut self, schema: &SchemaKey) -> Result<Vec<DeploymentRow>> {
                self.assert_partition_key(schema)?;
                let prefix = SchemaDeploymentKey::builder()
                    .partition_key(schema.partition_key())
                    .schema(schema.clone());
                scan_rows(self, prefix, |_, value| decode_deployment(value))
            }

            async fn find_deployment_by_version_id(
                &mut self,
                schema: &SchemaKey,
                version_id: &str,
            ) -> Result<Option<DeploymentId>> {
                self.assert_partition_key(schema)?;
                let key = SchemaVersionIdIndexKey {
                    partition_key: schema.partition_key(),
                    schema: schema.clone(),
                    version_id: ReString::new(version_id),
                };
                let entry = get_row(self, key, decode_row::<DeploymentRef>)?;
                Ok(entry.map(|entry| entry.deployment_id))
            }

            async fn find_deployments_by_endpoint(
                &mut self,
                schema: &SchemaKey,
                endpoint: &DeploymentEndpoint,
            ) -> Result<Vec<DeploymentId>> {
                self.assert_partition_key(schema)?;
                let prefix = SchemaEndpointIndexKey::builder()
                    .partition_key(schema.partition_key())
                    .schema(schema.clone())
                    .endpoint(ReString::new(endpoint.as_str()));
                scan_rows(self, prefix, |mut key, _| {
                    Ok(SchemaEndpointIndexKey::deserialize_from(&mut key)?.deployment_id)
                })
            }

            async fn find_highest_service_revision(
                &mut self,
                schema: &SchemaKey,
                service_name: &ServiceName,
            ) -> Result<Option<(ServiceRevision, DeploymentId)>> {
                self.assert_partition_key(schema)?;
                find_highest_service_revision(self, schema, service_name)
            }

            async fn get_service(
                &mut self,
                schema: &SchemaKey,
                service_name: &ServiceName,
            ) -> Result<Option<ServiceRow>> {
                self.assert_partition_key(schema)?;
                let key = SchemaServiceKey {
                    partition_key: schema.partition_key(),
                    schema: schema.clone(),
                    service_name: service_name.clone(),
                };
                get_row(self, key, decode_row)
            }

            async fn list_services(
                &mut self,
                schema: &SchemaKey,
            ) -> Result<Vec<(ServiceName, ServiceRow)>> {
                self.assert_partition_key(schema)?;
                let prefix = SchemaServiceKey::builder()
                    .partition_key(schema.partition_key())
                    .schema(schema.clone());
                scan_rows(self, prefix, |mut key, value| {
                    let key = SchemaServiceKey::deserialize_from(&mut key)?;
                    Ok((key.service_name, decode_row(value)?))
                })
            }
        }
    };
}

impl_read_schema_table!(PartitionStore);
impl_read_schema_table!(PartitionStoreTransaction<'_>);

impl PartitionStoreTransaction<'_> {
    fn put_schema_row(
        &mut self,
        key: impl EncodeTableKey,
        row: &impl bilrost::Message,
    ) -> Result<()> {
        let value = {
            let buffer = self.cleared_value_buffer_mut(row.encoded_len());
            row.encode(buffer)
                .map_err(|err| StorageError::Generic(err.into()))?;
            buffer.split()
        };
        self.put_kv_raw(key, value)
    }
}

/// The entry of a deployment in the index over version ids.
fn version_id_key(schema: &SchemaKey, row: &DeploymentRow) -> Option<SchemaVersionIdIndexKey> {
    Some(SchemaVersionIdIndexKey {
        partition_key: schema.partition_key(),
        schema: schema.clone(),
        version_id: ReString::new(row.version_id()?),
    })
}

/// The entry of a deployment in the index over endpoints.
fn endpoint_key(schema: &SchemaKey, row: &DeploymentRow) -> Option<SchemaEndpointIndexKey> {
    Some(SchemaEndpointIndexKey {
        partition_key: schema.partition_key(),
        schema: schema.clone(),
        endpoint: ReString::new(row.endpoint()?.as_str()),
        deployment_id: row.id(),
    })
}

/// The entries of a deployment in the index over service revisions.
fn service_revision_keys(
    schema: &SchemaKey,
    row: &DeploymentRow,
) -> impl Iterator<Item = SchemaServiceRevisionIndexKey> {
    row.service_revisions()
        .map(|(service_name, revision)| SchemaServiceRevisionIndexKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            service_name: ServiceName::new(service_name),
            revision: Reverse(revision),
            deployment_id: Reverse(row.id()),
        })
}

fn delete_index_entries<S: StorageAccess>(
    storage: &mut S,
    schema: &SchemaKey,
    row: &DeploymentRow,
) -> Result<()> {
    if let Some(key) = version_id_key(schema, row) {
        storage.delete_key(&key)?;
    }
    if let Some(key) = endpoint_key(schema, row) {
        storage.delete_key(&key)?;
    }
    for key in service_revision_keys(schema, row) {
        storage.delete_key(&key)?;
    }
    Ok(())
}

impl WriteSchemaTable for PartitionStoreTransaction<'_> {
    fn put_schema_head(&mut self, schema: &SchemaKey, head: &SchemaHeadRow) -> Result<()> {
        self.assert_partition_key(schema)?;
        let key = SchemaHeadKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
        };
        self.put_schema_row(key, head)
    }

    fn put_deployment(
        &mut self,
        schema: &SchemaKey,
        previous: Option<&DeploymentRow>,
        deployment: &DeploymentRow,
    ) -> Result<()> {
        self.assert_partition_key(schema)?;
        if let Some(previous) = previous {
            debug_assert_eq!(previous.id(), deployment.id());
            delete_index_entries(self, schema, previous)?;
        }

        if let Some(key) = version_id_key(schema, deployment) {
            self.put_schema_row(
                key,
                &DeploymentRef {
                    deployment_id: deployment.id(),
                },
            )?;
        }
        if let Some(key) = endpoint_key(schema, deployment) {
            self.put_kv_raw(key, [])?;
        }
        for key in service_revision_keys(schema, deployment) {
            self.put_kv_raw(key, [])?;
        }

        let key = SchemaDeploymentKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            deployment_id: deployment.id(),
        };
        self.put_schema_row(key, deployment)
    }

    fn put_deployment_json_schemas(
        &mut self,
        schema: &SchemaKey,
        id: &DeploymentId,
        json_schemas: &DeploymentJsonSchemasRow,
    ) -> Result<()> {
        self.assert_partition_key(schema)?;
        let key = SchemaDeploymentJsonSchemasKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            deployment_id: *id,
        };
        if json_schemas.is_empty() {
            self.delete_key(&key)
        } else {
            self.put_schema_row(key, json_schemas)
        }
    }

    fn delete_deployment(&mut self, schema: &SchemaKey, deployment: &DeploymentRow) -> Result<()> {
        self.assert_partition_key(schema)?;
        delete_index_entries(self, schema, deployment)?;
        self.delete_key(&SchemaDeploymentJsonSchemasKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            deployment_id: deployment.id(),
        })?;
        self.delete_key(&SchemaDeploymentKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            deployment_id: deployment.id(),
        })
    }

    fn put_service(
        &mut self,
        schema: &SchemaKey,
        service_name: &ServiceName,
        service: &ServiceRow,
    ) -> Result<()> {
        self.assert_partition_key(schema)?;
        let key = SchemaServiceKey {
            partition_key: schema.partition_key(),
            schema: schema.clone(),
            service_name: service_name.clone(),
        };
        self.put_schema_row(key, service)
    }
}
