// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_encoding::BilrostNewType;
use restate_util_string::{
    Interned, ReString, RestateString, RestrictedValue, RestrictedValueError,
};

use crate::identifiers::partitioner::HashPartitioner;
use crate::identifiers::{PartitionKey, WithPartitionKey};

/// Name of a schema: an independent set of deployments and services.
///
/// The partition that owns the schema's rows, its home partition, follows from this name. How the
/// name maps to a partition key must therefore never change.
#[derive(
    derive_more::Display,
    derive_more::Debug,
    Clone,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    BilrostNewType,
)]
#[debug("{}", _0)]
#[display("{}", _0)]
#[repr(transparent)]
pub struct SchemaKey(Interned<RestrictedValue<ReString>>);

impl SchemaKey {
    /// Name of the schema that always exists.
    pub const DEFAULT_NAME: &'static str = "default";

    /// Validates `name`: 1 to 36 ASCII letters, digits, `_`, `.` or `-`.
    pub fn try_new(name: &str) -> Result<Self, RestrictedValueError> {
        Ok(Self(Interned::non_interned(RestateString::try_new(name)?)))
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl Default for SchemaKey {
    fn default() -> Self {
        Self::try_new(Self::DEFAULT_NAME).expect("valid name")
    }
}

impl WithPartitionKey for SchemaKey {
    #[inline]
    fn partition_key(&self) -> PartitionKey {
        HashPartitioner::compute_partition_key(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_key() {
        assert_eq!(SchemaKey::default().as_str(), "default");
        // Changing this moves the default schema to a different partition.
        assert_eq!(SchemaKey::default().partition_key(), 347333644958415085);

        assert_eq!(
            SchemaKey::try_new("tenant-42").unwrap().as_str(),
            "tenant-42"
        );
        assert!(SchemaKey::try_new("").is_err());
        assert!(SchemaKey::try_new("a/b").is_err());
    }
}
