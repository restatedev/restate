// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `sys_journal` over both stored journal layouts, as two sources of one schema.

use std::cell::Cell;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_partition_store::blob_table::WithBlobs;
use restate_partition_store::journal_scan::{JournalTable, JournalV2Table};
use restate_partition_store::lookup::LookupBinding;
use restate_storage_api::Result;
use restate_storage_api::journal_table::JournalEntry;
use restate_storage_api::journal_table_v2::StoredEntry;
use restate_storage_api::protobuf_types::PartitionStoreProtobufValue;
use restate_storage_query_api::schema::RecordProgress;
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::tables::journal::{
    Journal, JournalColumn, JournalDomains, JournalRowWriter, JournalView, named_journal_entries,
};
use restate_storage_query_api::{PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::identifiers::{InvocationId, InvocationUuid, JournalEntryId, PartitionKey};
use restate_util_string::ReString;

use crate::QuerySource;
use crate::context::SelectPartitions;
use crate::schema_scan::LookupScanner;
use crate::sharding::PartitionSource;
use crate::source_registry::SourceRegistry;
use crate::statistics::{RowEstimate, TableStatisticsBuilder};
use crate::table_providers::PartitionedTableProvider;

mod row;
#[cfg(test)]
mod tests;

crate::tables::table_adapter!(pub(crate) SysJournalTable, Journal);

/// Entries of service protocol versions below 4.
#[derive(Debug, Clone)]
pub(crate) struct JournalV1Source;
/// Entries of service protocol version 4 and later.
#[derive(Debug, Clone)]
pub(crate) struct JournalV2Source;

impl QuerySource for JournalV1Source {
    type Schema = Journal;

    fn identity() -> ReString {
        "sys_journal.v1".into()
    }
}
impl QuerySource for JournalV2Source {
    type Schema = Journal;

    fn identity() -> ReString {
        "sys_journal.v2".into()
    }
}
impl PartitionSource for JournalV1Source {
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] = <<JournalV1Binding as restate_storage_query_api::SchemaBinding>::Table as restate_storage_query_api::Table>::NATIVE_ORDERS;
    const ID_COLUMN: Option<JournalColumn> = Some(JournalColumn::Id);
    /// A finite set of invocation IDs and indexes is looked up instead of read.
    const PRIMARY_ACCESS: Option<crate::access::SelectPrimary> =
        Some(crate::access::select_lookup::<JournalV1Binding>);
}
impl PartitionSource for JournalV2Source {
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] = <<JournalV2Binding as restate_storage_query_api::SchemaBinding>::Table as restate_storage_query_api::Table>::NATIVE_ORDERS;
    const ID_COLUMN: Option<JournalColumn> = Some(JournalColumn::Id);
    /// A finite set of invocation IDs and indexes is looked up instead of read.
    const PRIMARY_ACCESS: Option<crate::access::SelectPrimary> =
        Some(crate::access::select_lookup::<JournalV2Binding>);
}

impl SysJournalTable {
    pub(crate) fn create_provider(
        partitions: impl SelectPartitions,
        sources: &SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        // Larger than a subquery that names a few invocations, so that the
        // hash join of `id IN (SELECT ...)` builds on the subquery and the
        // journal, probed, reads only the entries the join's keys name; at
        // query parallelism 1 it would build on the whole journal. An
        // invocation ID alone is no journal key: no column statistics.
        let statistics = TableStatisticsBuilder::<Journal>::new()
            .with_num_rows_estimate(RowEstimate::Large)
            .build();
        Arc::new(
            PartitionedTableProvider::declared::<JournalV1Source>(partitions, sources)
                .with_source::<JournalV2Source>(sources)
                .with_statistics(statistics),
        )
    }

    pub(crate) fn register_scanners(sources: &SourceRegistry) {
        sources.register_declared_scanner::<JournalV1Source>(Arc::new(LookupScanner::<
            JournalV1Binding,
        >::new()));
        sources.register_declared_scanner::<JournalV2Source>(Arc::new(LookupScanner::<
            JournalV2Binding,
        >::new()));
    }
}

fn entry_id(partition_key: PartitionKey, uuid: InvocationUuid, index: u32) -> JournalEntryId {
    JournalEntryId::from_parts(InvocationId::from_parts(partition_key, uuid), index)
}

/// A binding of one stored journal layout to `sys_journal`: `decode` decodes a
/// record's entry, `header` takes its [`Header`](row::Header), and `write` writes
/// its row. A record the sink's prefilter rejects on its header isn't written:
/// no blob is read, nothing decoded further.
macro_rules! journal_binding {
    (@entry $key:ident, $value:ident, $decode:expr) => {
        $key.decode_all().and_then(|key| {
            let id = entry_id(key.partition_key, key.invocation_uuid, key.journal_index);
            Ok((id, ($decode)(&mut $value)?))
        })
    };
    ($binding:ident {
        table: $table:ty,
        prepared_by: $physical:ty,
        record: ($key:ident, $value:ident $(, $blobs:ident)?),
        decode: $decode:expr,
        header: $header:path,
        write: $write:expr $(,)?
    }) => {
        pub(crate) enum $binding {}

        impl SchemaBinding for $binding {
            type Schema = Journal;
            type Table = $table;
            type Materializer = ();

            const PREFILTER_COLUMNS: &'static [JournalColumn] = row::PREFILTER_COLUMNS;

            fn materialize_next(
                ($key, mut $value $(, $blobs)?): <Self::Table as Table>::Record<'_>,
                _: &mut (),
                emit: &mut impl RowSink<Journal>,
            ) -> Result<RecordProgress> {
                let (id, entry) = journal_binding!(@entry $key, $value, $decode)?;
                if emit.admits(|prefilter| $header(id, &entry).row().matches(prefilter)) {
                    let emitted =
                        emit_row(&mut |view| emit.append(view), |row| ($write)(row, id, &entry));
                    if let ControlFlow::Break(result) = emitted {
                        result?;
                    }
                }
                Ok(RecordProgress::Done)
            }

            fn prepare(selection: &Selection<Journal>) -> Result<PreparedRead<$table>> {
                <$physical>::prepare(selection).map(PreparedRead::of)
            }

            fn materialize(
                ($key, mut $value $(, $blobs)?): <Self::Table as Table>::Record<'_>,
                emit: &mut impl for<'a> FnMut(JournalView<'a>) -> ControlFlow<Result<()>>,
            ) -> ControlFlow<Result<()>> {
                match journal_binding!(@entry $key, $value, $decode) {
                    Ok((id, entry)) => emit_row(emit, |row| ($write)(row, id, &entry)),
                    Err(error) => ControlFlow::Break(Err(error)),
                }
            }
        }

        /// Every combination of finitely many invocation IDs and indexes, up to
        /// `MAX_LOOKUP_ENTRIES`, is looked up instead of read.
        impl LookupBinding for $binding {
            fn lookup_ids(domains: &JournalDomains) -> Domain<(InvocationId, u32)> {
                named_journal_entries(domains)
            }
        }
    };
}

/// Emits the row `write` writes. The row writer can't fail, so a row that fails
/// to be written, as when reading its blob fails, fails the read once emitted.
fn emit_row(
    emit: &mut impl for<'a> FnMut(JournalView<'a>) -> ControlFlow<Result<()>>,
    write: impl Fn(&mut JournalRowWriter<'_>) -> Result<()>,
) -> ControlFlow<Result<()>> {
    let failed = Cell::new(None);
    let emitted = emit(JournalView(&|row| {
        if let Err(error) = write(row) {
            failed.set(Some(error));
        }
    }));
    match failed.into_inner() {
        Some(error) => ControlFlow::Break(Err(error)),
        None => emitted,
    }
}

journal_binding!(JournalV1Binding {
    table: JournalTable,
    prepared_by: JournalTable,
    record: (key, value),
    decode: |value: &mut &[u8]| JournalEntry::decode(value),
    header: row::Header::v1,
    write: |row: &mut JournalRowWriter<'_>, id, entry: &JournalEntry| {
        row::write_v1(row, id, entry);
        Ok(())
    },
});
// An entry's content stored in a blob is read only for the columns showing it.
journal_binding!(JournalV2Binding {
    table: WithBlobs<JournalV2Table>,
    prepared_by: JournalV2Table,
    record: (key, value, blobs),
    decode: |value: &mut &[u8]| StoredEntry::decode(value)
        .map(|entry| entry.0.try_into_inline().map_err(Box::new)),
    header: row::Header::v2,
    write: |row: &mut JournalRowWriter<'_>, id, entry: &_| row::write_v2(row, id, entry, blobs),
});
