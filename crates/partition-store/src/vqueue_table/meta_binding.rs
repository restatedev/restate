// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Query reads of vqueue metadata.
//!
//! Keys store `kind | partition_key | length | digest`: the vqueue ID's partition
//! key forms the header and the rest of the ID is a fixed-width, mem-comparable
//! ordered field. A selection narrows the header, to the partition keys of its
//! IDs, scopes, or an unscoped object's lock name, and an ID restriction positions
//! the iterator at that queue's key. Many queues can share a partition key (every
//! queue of one scope), and they are skipped by seeking, not read.

use std::ops::ControlFlow;

use bilrost::BorrowedMessage;

use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::metadata::VQueueMetaRef;
use restate_storage_query_api::ordering::{NativeOrder, OrderFunction, OrderInput, OrderTerm};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::tables::vqueue_meta::{
    VQueueMetaView, VqueueMeta, VqueueMetaClause, VqueueMetaColumn, VqueueMetaDomains,
    partition_keys,
};
use restate_storage_query_api::{PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::vqueues::VQueueId;

use crate::keys::codecs::VQueueIdSuffixCodec;
use crate::keys::header::{KeySchema, PartitionKeyHeader, prepare_partition_keyed};
use crate::keys::selection::codec::FieldPredicateCodec;
use crate::keys::selection::{KeySelection, OrderedKeyField, OrderedKeySchema};
use crate::keys::{DecodeTableKey, KeyDecode, KeyDecoder, KeyKind};
use crate::lookup::LookupBinding;
use crate::table::PhysicalTable;
use crate::{Result, break_on_err};

use super::MetaKey;

/// Physical vqueue metadata records using the existing key and value encodings.
pub enum VQueueMetaTable {}

impl Table for VQueueMetaTable {
    type Record<'a> = (KeyDecoder<'a, MetaKey>, &'a [u8]);
    type Scan = KeySelection<MetaKey>;
    /// Keys are the queue ID's bytes, which start with its partition key.
    const NATIVE_ORDERS: &'static [NativeOrder] = &[
        &[OrderTerm::Column("partition_key")],
        &[OrderTerm::Function(OrderFunction::VQueueId)],
    ];

    fn order_key<R>(
        (key, _): &Self::Record<'_>,
        function: OrderFunction,
        with: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        let (id,) = key.decode_all().ok()?.split();
        id.order_key(function, with)
    }
}

impl PhysicalTable for VQueueMetaTable {
    type Key = MetaKey;
}

impl KeySchema for MetaKey {
    type Header = PartitionKeyHeader<Self>;

    fn decoder(key: &[u8]) -> Result<KeyDecoder<'_, Self>> {
        // The vqueue ID includes the partition key. Retain the full key.
        Ok(KeyDecoder::from_payload(key))
    }
}

impl OrderedKeySchema for MetaKey {
    const KEY_KIND: KeyKind = KeyKind::VQueueMeta;
    const FIELDS: &'static [OrderedKeyField] = &[OrderedKeyField::new::<VQueueIdSuffixCodec>("id")];
}

impl KeyDecode for MetaKey {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        Self::deserialize_from(source)
    }
}

pub enum VQueueMetaBinding {}

/// A queue's ID is the metadata table's complete key.
impl LookupBinding for VQueueMetaBinding {
    fn lookup_ids(domains: &VqueueMetaDomains) -> Domain<VQueueId> {
        domains.id.clone()
    }
}

impl SchemaBinding for VQueueMetaBinding {
    type Schema = VqueueMeta;
    type Table = VQueueMetaTable;
    type Materializer = ();

    fn materialize_next(
        record: <Self::Table as Table>::Record<'_>,
        _: &mut (),
        emit: &mut impl RowSink<Self::Schema>,
    ) -> Result<RecordProgress> {
        row_written(Self::materialize_projected(record, emit))?;
        Ok(RecordProgress::Done)
    }

    fn prepare(selection: &Selection<VqueueMeta>) -> Result<PreparedRead<VQueueMetaTable>> {
        // Only these partition keys can hold matching queues: a scoped queue is
        // under its scope's hash, a virtual object's unscoped queue under its
        // lock name's key's hash. The rule takes two columns, so it is derived
        // up front, with the partition-key clauses, and given for each clause on
        // these columns: intersecting it again changes nothing.
        let (mut keys, mut scope, mut lock_name) = (Domain::all(), Domain::all(), Domain::all());
        if let Selection::Predicates(columns) = selection {
            for column in [
                VqueueMetaColumn::PartitionKey,
                VqueueMetaColumn::Scope,
                VqueueMetaColumn::LockName,
            ] {
                for clause in columns.for_column(column) {
                    match clause {
                        VqueueMetaClause::PartitionKey(predicate) => {
                            keys = keys.intersect(predicate.into())
                        }
                        VqueueMetaClause::Scope(predicate) => {
                            scope = scope.intersect(predicate.into())
                        }
                        VqueueMetaClause::LockName(predicate) => {
                            lock_name = lock_name.intersect(predicate.into())
                        }
                        _ => {}
                    }
                }
            }
        }
        let derived = partition_keys(keys, scope, &lock_name);
        let (request, precision) = prepare_partition_keyed(
            selection,
            &[
                VqueueMetaColumn::PartitionKey,
                VqueueMetaColumn::Id,
                VqueueMetaColumn::Scope,
                VqueueMetaColumn::LockName,
            ],
            |clause| match clause {
                VqueueMetaClause::Id(predicate) => {
                    Some(Domain::from(predicate).map_values(|id| id.partition_key()))
                }
                VqueueMetaClause::PartitionKey(_)
                | VqueueMetaClause::Scope(_)
                | VqueueMetaClause::LockName(_) => Some(derived.clone()),
                _ => None,
            },
            |clause, literals| match clause {
                VqueueMetaClause::Id(predicate) => {
                    VQueueIdSuffixCodec::try_prepare_value(predicate, literals)
                }
                _ => Ok(None),
            },
        )?;
        Ok(PreparedRead::new(request, precision))
    }

    fn materialize(
        (key, value): <Self::Table as Table>::Record<'_>,
        emit: &mut impl for<'a> FnMut(VQueueMetaView<'a>) -> ControlFlow<Result<()>>,
    ) -> ControlFlow<Result<()>> {
        let (id,) = break_on_err(key.decode_all())?.split();
        let meta = break_on_err(
            VQueueMetaRef::decode_borrowed(value).map_err(StorageError::BilrostDecode),
        )?;
        emit(VQueueMetaView {
            id: &id,
            meta: &meta,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use restate_storage_query_api::selection::{Selection, SelectionPrecision, ValuePredicate};
    use restate_storage_query_api::tables::vqueue_meta::VqueueMetaClause;
    use restate_storage_query_api::{PreparedRead, SchemaBinding};
    use restate_types::sharding::KeyRange;
    use restate_types::vqueues::VQueueId;

    use crate::keys::FixedLengthTableKey;
    use crate::table::navigate;

    use super::{MetaKey, VQueueMetaBinding, VQueueMetaTable};

    #[test]
    fn vqueue_ids_position_metadata_reads() {
        // Equal digests across partition keys model the cross product the header
        // interval admits.
        let mut ids: Vec<_> = [6, 7, 8, 9]
            .into_iter()
            .flat_map(|partition_key| {
                (0..128).map(move |queue| VQueueId::custom(partition_key, format!("q{queue}")))
            })
            .collect();
        ids.sort();
        let keys: Vec<_> = ids.iter().map(|id| MetaKey::from(id).to_bytes()).collect();
        let read = |clause| {
            let prepared: PreparedRead<VQueueMetaTable> =
                VQueueMetaBinding::prepare(&Selection::All.and(clause)).unwrap();
            let (matches, visited) =
                navigate(Arc::clone(prepared.request()), KeyRange::FULL, &keys);
            let matches: Vec<_> = matches.into_iter().map(|index| &ids[index]).collect();
            (matches, visited, prepared.precision())
        };
        let id = |partition_key, queue: u32| VQueueId::custom(partition_key, format!("q{queue}"));

        // One queue among the 128 sharing its partition key.
        let (matches, visited, precision) =
            read(VqueueMetaClause::Id(ValuePredicate::Equal(id(7, 5))));
        assert_eq!(matches, [&id(7, 5)]);
        assert_eq!(precision, SelectionPrecision::Inexact);
        assert_eq!(visited, 1, "id_bounds_read_to_one_key");

        // IDs on partition keys 6 and 9: the read lists those two headers, seeks
        // from one to the other without visiting the 256 queues on 7 and 8, and
        // seeks both suffixes under each, so residuals reject the crossed records.
        let (matches, visited, _) = read(VqueueMetaClause::Id(ValuePredicate::In(vec![
            id(6, 5),
            id(9, 9),
        ])));
        let mut crossed = [id(6, 5), id(6, 9), id(9, 5), id(9, 9)];
        crossed.sort();
        assert_eq!(matches, crossed.iter().collect::<Vec<_>>());
        assert_eq!(visited, 9, "ids_seek_between_listed_partition_keys");
    }
}
