// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shared query interfaces: the query engine contract, and the logical schemas
//! and typed selections that query adapters and storage implementations share.
//!
//! - [`schema`] declares logical tables: their columns, native value types, SQL
//!   view and sharding. [`define_schema!`] generates a schema from one column list.
//! - [`selection`] states which rows of a schema a read must return, as typed
//!   conditions on its columns, and derives candidate domains from SQL predicates.
//! - [`scan`] is the physical side: a table's records and prepared read requests,
//!   as storage defines them, read directly or on a query IO worker. A [`SchemaBinding`]
//!   connects a physical table to a logical schema, so a selection can be prepared
//!   and records become rows.
//! - [`tables`] holds the declarations of the SQL catalog's tables.
//!
//! Physical key layouts, encodings and scan bounds stay in storage crates.

mod diagnostics;
mod engine;
pub mod errors;
mod metric_definitions;
pub mod ordering;
pub mod scan;
pub mod schema;
pub mod selection;
pub mod table_docs;
pub mod tables;
mod writer;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

pub use scan::{RecordsOf, Table};
pub use schema::{
    AsyncRowSink, LogicalSchema, PreparedRead, RowBuilder, RowSink, SchemaBinding, SelectionSchema,
    ShardingScheme,
};

use std::any::Any;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
pub use datafusion::physical_plan::metrics;

use restate_util_string::ReString;

#[cfg(any(test, feature = "test-util"))]
pub use diagnostics::running_queries_of;
pub use diagnostics::{
    OperatorMetrics, PendingQueryEnd, QueryDiagnostics, QueryEnd, QueryMetadata,
    QueryOperatorStats, QueryStats, QueryStatus, submit_metrics,
};
pub use engine::{
    NodeWarning, NodeWarnings, QUERY_CLIENT_HEADER, QUERY_ORIGIN_HEADER, QueryEngine,
    QueryEngineVersion, QueryOptions, QueryResult, QuerySession, SessionOptions, SessionTable,
};
pub use metric_definitions::describe_metrics;
pub use writer::{RecordBatchWriter, WriteRecordBatchStream};

/// A marker identifying a query source independently of its session-local SQL name.
pub trait QueryEngineTable: Any + Send + Sync + Clone + std::fmt::Debug + 'static {
    /// A stable unique identifier for this table. The identifier
    /// must be consistent across all nodes and unique in its bare form
    /// across catalogs and schema prefixes.
    fn identity() -> ReString;
}

/// An engine-independent scanner for node-local or global, non-partitioned data.
///
/// This query-source interface returns Arrow batches for SQL projections and
/// filters. [`scan::Scan`] executes prepared physical reads on query IO workers,
/// lending storage records to typed consumers before they become Arrow batches.
pub trait Scan: std::fmt::Debug + Send + Sync + 'static {
    /// Checks whether the backing source is ready to answer queries (for example, that required
    /// metadata has loaded). Called at planning time so even compound queries (`UNION ALL`,
    /// joins) fail before emitting any rows.
    fn check_ready(&self) -> datafusion::common::Result<()> {
        Ok(())
    }

    fn scan(
        &self,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> SendableRecordBatchStream;

    /// Like [`Self::scan`], but allows failing synchronously before returning a stream (for
    /// example, when required metadata has not been loaded yet) so execution fails before
    /// emitting partial batches.
    fn try_scan(
        &self,
        projection: SchemaRef,
        filters: &[Expr],
        batch_size: usize,
        limit: Option<usize>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        Ok(self.scan(projection, filters, batch_size, limit))
    }
}
