// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Query reads of the scope counters. Equality and IN on scope and service name
//! position the iterator: a scope also restricts the read to its partition key.
//! Ranges, prefixes and the other columns remain residual.

use std::ops::ControlFlow;

use restate_storage_query_api::ordering::{NativeOrder, OrderTerm};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{Selection, SelectionPrecision};
use restate_storage_query_api::tables::scope_counters::{
    ScopeCounters, ScopeCountersClause, ScopeCountersColumn, ScopeCountersRow,
};
use restate_storage_query_api::{LogicalSchema, PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::identifiers::partitioner::HashPartitioner;
use restate_types::vqueues::EntryKind;

use crate::keys::codecs::{DelimitedBytesCodec, U8Codec};
use crate::keys::header::{KeySchema, PartitionKeyHeader, restrict_partition_keys};
use crate::keys::selection::codec::prepare_members;
use crate::keys::selection::{KeySelection, OrderedKeyField, OrderedKeySchema};
use crate::keys::{DecodeTableKey, KeyDecode, KeyDecoder, KeyKind};
use crate::table::PhysicalTable;
use crate::{Result, break_on_err};

use super::{ScopeCountersKey, decode_counts};

/// The stored scope counters.
pub enum ScopeCountersTable {}

impl Table for ScopeCountersTable {
    type Record<'a> = (KeyDecoder<'a, ScopeCountersKey>, &'a [u8]);
    type Scan = KeySelection<ScopeCountersKey>;
    /// Keys start with the partition key; the strings after it are
    /// length-delimited and don't sort like the columns showing them.
    const NATIVE_ORDERS: &'static [NativeOrder] = &[&[OrderTerm::Column("partition_key")]];
}

impl PhysicalTable for ScopeCountersTable {
    type Key = ScopeCountersKey;
}

impl KeySchema for ScopeCountersKey {
    type Header = PartitionKeyHeader<Self>;

    fn decoder(key: &[u8]) -> Result<KeyDecoder<'_, Self>> {
        // The owned key includes its partition key. Retain the full key.
        Ok(KeyDecoder::from_payload(key))
    }
}

impl KeyDecode for ScopeCountersKey {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        Self::deserialize_from(source)
    }
}

impl OrderedKeySchema for ScopeCountersKey {
    const KEY_KIND: KeyKind = KeyKind::ScopeCounters;
    const FIELDS: &'static [OrderedKeyField] = &[
        OrderedKeyField::new::<DelimitedBytesCodec>("scope"),
        OrderedKeyField::new::<Option<DelimitedBytesCodec>>("l1"),
        OrderedKeyField::new::<Option<DelimitedBytesCodec>>("l2"),
        OrderedKeyField::new::<DelimitedBytesCodec>("service_name"),
        OrderedKeyField::new::<Option<DelimitedBytesCodec>>("handler"),
        OrderedKeyField::new::<U8Codec>("kind"),
    ];
}

pub enum ScopeCountersBinding {}

impl SchemaBinding for ScopeCountersBinding {
    type Schema = ScopeCounters;
    type Table = ScopeCountersTable;
    type Materializer = ();

    fn materialize_next(
        record: <Self::Table as Table>::Record<'_>,
        _: &mut (),
        emit: &mut impl RowSink<Self::Schema>,
    ) -> Result<RecordProgress> {
        row_written(Self::materialize_projected(record, emit))?;
        Ok(RecordProgress::Done)
    }

    fn prepare(selection: &Selection<ScopeCounters>) -> Result<PreparedRead<ScopeCountersTable>> {
        let request = KeySelection::for_key_fields(selection, |clause, literals| {
            Ok(match clause {
                ScopeCountersClause::Scope(predicate)
                | ScopeCountersClause::ServiceName(predicate) => {
                    prepare_members::<DelimitedBytesCodec, _>(predicate, literals, |value| {
                        Some(value.as_bytes())
                    })
                }
                _ => None,
            })
        })?;
        let columns = match selection {
            Selection::All | Selection::Empty => {
                return Ok(PreparedRead::new(request, SelectionPrecision::Exact));
            }
            Selection::Predicates(columns) => columns,
        };
        let (mut keys, mut scopes) = (Domain::all(), Domain::all());
        for column in [
            ScopeCountersColumn::PartitionKey,
            ScopeCountersColumn::Scope,
        ] {
            for clause in columns.for_column(column) {
                match clause {
                    ScopeCountersClause::PartitionKey(predicate) => {
                        keys = keys.intersect(predicate.into())
                    }
                    ScopeCountersClause::Scope(predicate) => {
                        scopes = scopes.intersect(predicate.into())
                    }
                    _ => {}
                }
            }
        }
        // A scope's counters are under its hash.
        let keys = keys
            .intersect(scopes.map_values(|scope| HashPartitioner::compute_partition_key(scope)));
        Ok(PreparedRead::new(
            restrict_partition_keys(request, &keys),
            SelectionPrecision::Inexact,
        ))
    }

    fn materialize(
        (key, value): <Self::Table as Table>::Record<'_>,
        emit: &mut impl for<'a> FnMut(
            <Self::Schema as LogicalSchema>::Row<'a>,
        ) -> ControlFlow<Result<()>>,
    ) -> ControlFlow<Result<()>> {
        let key = break_on_err(key.decode_all())?;
        let counts = break_on_err(decode_counts(value))?;
        emit(&ScopeCountersRow {
            partition_key: key.partition_key,
            scope: key.scope,
            l1: key.l1,
            l2: key.l2,
            service_name: key.service_name.into(),
            handler: key.handler,
            kind: EntryKind::from_repr(key.kind).unwrap_or(EntryKind::Unknown),
            num_admitted_total: counts.admitted,
            num_succeeded_total: counts.succeeded,
            num_failed_total: counts.failed,
            num_killed_total: counts.killed,
            num_cancelled_total: counts.cancelled,
            num_journal_entries_total: counts.journal_entries,
            journal_entry_bytes_total: counts.journal_bytes,
        })
    }
}
