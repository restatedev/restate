// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `sys_scope_counters`, read through the partition-store binding. A scope's
//! counters live under its partition key alone, so rows need no summing.

use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_partition_store::scope_counters_table::ScopeCountersBinding;
use restate_storage_query_api::tables::scope_counters::ScopeCounters;

use crate::context::SelectPartitions;
use crate::schema_scan::SchemaScanner;
use crate::sharding::PartitionSource;
use crate::source_registry::SourceRegistry;
use crate::table_providers::{PartitionedTableProvider, ScanPartition};

#[cfg(test)]
mod tests;

crate::tables::table_adapter!(pub(crate) SysScopeCountersTable, ScopeCounters);

impl PartitionSource for SysScopeCountersTable {
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] = <<ScopeCountersBinding as restate_storage_query_api::SchemaBinding>::Table as restate_storage_query_api::Table>::NATIVE_ORDERS;
}

impl SysScopeCountersTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        Arc::new(PartitionedTableProvider::declared::<Self>(
            partitions, sources,
        ))
    }

    pub(crate) fn create_local_scanner() -> impl ScanPartition {
        SchemaScanner::<ScopeCountersBinding>::new()
    }
}
