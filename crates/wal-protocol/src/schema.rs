// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::bilrost_storage_encode_decode;
use restate_types::identifiers::{PartitionProcessorRpcRequestId, WithPartitionKey};
use restate_types::logs::{HasRecordKeys, Keys};
use restate_types::schema::SchemaKey;
use restate_types::schema::change::SchemaChange;
use restate_types::sharding::PartitionKey;

/// Changes a schema stored in the partition store of its home partition.
///
/// Only proposed once the partition enabled
/// [`EnableSchemaTable`](restate_types::partitions::PartitionFeatureChange::EnableSchemaTable):
/// versions before v1.8.3 can't decode it.
///
/// Since v1.8.3
#[derive(Debug, Clone, bilrost::Message)]
pub struct ChangeSchemaCommand {
    #[bilrost(tag(1))]
    pub schema: SchemaKey,
    /// The RPC request awaiting the outcome, if any.
    #[bilrost(tag(2))]
    pub request_id: Option<PartitionProcessorRpcRequestId>,
    #[bilrost(tag(3))]
    pub change: SchemaChange,
}

bilrost_storage_encode_decode!(ChangeSchemaCommand);

impl WithPartitionKey for ChangeSchemaCommand {
    fn partition_key(&self) -> PartitionKey {
        self.schema.partition_key()
    }
}

impl HasRecordKeys for ChangeSchemaCommand {
    fn record_keys(&self) -> Keys {
        Keys::Single(self.partition_key())
    }
}
