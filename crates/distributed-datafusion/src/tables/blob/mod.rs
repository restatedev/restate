// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `sys_blob`, read through the partition-store blob binding.

use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_partition_store::blob_table::BlobBinding;
use restate_storage_query_api::tables::blob::Blob;

use crate::context::SelectPartitions;
use crate::schema_scan::LookupScanner;
use crate::sharding::PartitionSource;
use crate::source_registry::SourceRegistry;
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

#[cfg(test)]
mod tests;

crate::tables::table_adapter!(pub(crate) SysBlobTable, Blob);

impl PartitionSource for SysBlobTable {
    /// A finite set of blob IDs is looked up instead of scanned.
    const PRIMARY_ACCESS: Option<crate::access::SelectPrimary> =
        Some(crate::access::select_lookup::<BlobBinding>);
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] =
        <<BlobBinding as restate_storage_query_api::SchemaBinding>::Table as restate_storage_query_api::Table>::NATIVE_ORDERS;
}

impl SysBlobTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        Arc::new(PartitionedTableProvider::declared::<Self>(
            partitions, sources,
        ))
    }

    pub(crate) fn create_local_scanner() -> impl ScanPartition {
        LookupScanner::<BlobBinding>::new()
    }
}
