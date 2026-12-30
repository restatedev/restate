// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `sys_scope_counters`, read through the partition-store binding the V2 engine
//! uses. A scope's counters live under its partition key alone, so the rows of
//! the partitions need no summing.

use std::ops::Bound::Included;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::physical_plan::PhysicalExpr;

use restate_partition_store::scope_counters_table::ScopeCountersBinding;
use restate_storage_query_api::selection::{Selection, ValuePredicate, compile};
use restate_storage_query_api::tables::scope_counters::{ScopeCounters, ScopeCountersClause};
use restate_storage_query_api::{LogicalSchema, QueryEngineTable};
use restate_types::sharding::KeyRange;
use restate_util_string::ReString;

use crate::context::SelectPartitions;
use crate::filter::FirstMatchingPartitionKeyExtractor;
use crate::remote_query_scanner_manager::RemoteScannerManager;
use crate::stats::StatTable;
use crate::table_providers::PartitionedTableProvider;
use crate::table_util::legacy_schema;

#[derive(Debug, Clone)]
pub(crate) struct SysScopeCountersTable;

impl QueryEngineTable for SysScopeCountersTable {
    fn identity() -> ReString {
        <ScopeCounters as LogicalSchema>::NAME.into()
    }
}

impl StatTable for SysScopeCountersTable {
    type Binding = ScopeCountersBinding;
    const SUM_PARTITIONS: bool = false;

    fn selection(
        range: KeyRange,
        initial: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Selection<ScopeCounters> {
        // Each scan of a partition reads only its own key range, so that scans of
        // several ranges of one partition don't return each other's rows.
        compile(initial).and(ScopeCountersClause::PartitionKey(ValuePredicate::Range {
            lower: Included(range.start()),
            upper: Included(range.end()),
        }))
    }

    fn create_provider(
        partition_selector: impl SelectPartitions,
        manager: &RemoteScannerManager,
    ) -> datafusion::common::Result<Arc<dyn TableProvider>> {
        Ok(Arc::new(PartitionedTableProvider::new(
            partition_selector,
            legacy_schema::<ScopeCounters>(),
            Vec::new(),
            manager.create_distributed_scanner::<Self>(),
            FirstMatchingPartitionKeyExtractor::default().with_scope("scope"),
        )))
    }
}
