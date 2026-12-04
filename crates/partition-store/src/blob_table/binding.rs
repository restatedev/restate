// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Query reads of blobs. A blob key is its key kind and the blob ID, which
//! starts with the blob's kind and creation second, not with its partition key:
//!
//! ```text
//! bl | kind | second | partition key | remainder
//! ```
//!
//! A scan covers every blob key of its store and keeps those whose ID's
//! partition key the partition owns: after a split, a store can still hold
//! blobs of the keys it gave away. The engines look blobs that equality and IN
//! on `id` name up by key instead ([`LookupBinding`]); every other condition is
//! checked on the rows.

use std::num::NonZeroUsize;
use std::ops::{ControlFlow, RangeBounds};

use anyhow::Context;
use bytes::Bytes;

use restate_storage_api::blob_table::Header;
use restate_storage_query_api::ordering::{NativeOrder, OrderTerm};
use restate_storage_query_api::schema::{RecordProgress, row_written};
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::selection::{Selection, SelectionPrecision};
use restate_storage_query_api::tables::blob::{Blob, BlobDomains, BlobView};
use restate_storage_query_api::{PreparedRead, RowSink, SchemaBinding, Table};
use restate_types::blob::BlobId;
use restate_types::identifiers::{PartitionKey, WithPartitionKey};

use super::{BlobHeader, BlobKey};
use crate::keys::header::{HeaderBounds, KeyHeader, KeySchema};
use crate::keys::selection::KeySelection;
use crate::keys::{KeyDecode, KeyDecoder, KeyKind};
use crate::lookup::{LookupBinding, LookupTable};
use crate::table::{PhysicalTable, ReadMetadata};
use crate::{Result, break_on_err};

/// Physical blob records.
pub enum BlobTable {}

impl Table for BlobTable {
    type Record<'a> = (KeyDecoder<'a, BlobKey>, &'a [u8]);
    type Scan = KeySelection<BlobKey>;
    /// Blob keys sort like the `id` text: an ID's text writes its bytes in an
    /// order-preserving base62 ([`BlobId`]), so a read in key order, a scan or a
    /// lookup, delivers `ORDER BY id`: by kind, second, partition key, then
    /// remainder.
    const NATIVE_ORDERS: &'static [NativeOrder] = &[&[OrderTerm::Column("id")]];
}

impl PhysicalTable for BlobTable {
    type Key = BlobKey;

    fn owns_record(key: KeyDecoder<'_, BlobKey>, metadata: &ReadMetadata<'_>) -> Result<bool> {
        let BlobKey { blob_id } = key.decode_all()?;
        Ok(metadata
            .partition
            .key_range
            .contains(&blob_id.partition_key()))
    }
}

impl LookupTable for BlobTable {
    type Id = BlobId;
    /// Small: a multi-get pins a batch of values, and blobs are large.
    const BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(16).unwrap();

    fn key(id: &BlobId) -> Option<BlobKey> {
        Some(BlobKey { blob_id: *id })
    }

    fn check_key(bytes: &[u8]) -> anyhow::Result<PartitionKey> {
        let raw = bytes
            .strip_prefix(KeyKind::Blob.as_bytes())
            .context("not a blob key")?;
        let id = BlobId::try_from_bytes(raw).context("invalid blob ID")?;
        Ok(id.partition_key())
    }
}

/// A finite set of blob IDs is looked up by key.
impl LookupBinding for BlobBinding {
    fn lookup_ids(domains: &BlobDomains) -> Domain<BlobId> {
        domains.id.clone()
    }
}

/// The header of blob keys: their key kind alone. It names no owner, so a read
/// covers the store's every blob ([`PhysicalTable::owns_record`] filters them).
pub enum BlobKeyHeader {}

impl KeyHeader for BlobKeyHeader {
    type Scope = ();

    const KEY_KIND: KeyKind = KeyKind::Blob;
    const LENGTH: usize = KeyKind::SERIALIZED_LENGTH;

    fn scope(_: &ReadMetadata<'_>) -> Result<()> {
        Ok(())
    }

    fn bounds((): ()) -> Option<HeaderBounds> {
        Some(HeaderBounds::prefix(
            Self::KEY_KIND,
            Bytes::from_static(Self::KEY_KIND.as_bytes()),
        ))
    }
}

impl KeySchema for BlobKey {
    type Header = BlobKeyHeader;
}

impl KeyDecode for BlobKey {
    fn decode(source: &mut &[u8]) -> Result<Self> {
        Ok(Self {
            blob_id: BlobId::decode(source)?,
        })
    }
}

pub enum BlobBinding {}

impl SchemaBinding for BlobBinding {
    type Schema = Blob;
    type Table = BlobTable;
    type Materializer = ();

    fn materialize_next(
        record: <Self::Table as Table>::Record<'_>,
        _: &mut (),
        emit: &mut impl RowSink<Self::Schema>,
    ) -> Result<RecordProgress> {
        row_written(Self::materialize_projected(record, emit))?;
        Ok(RecordProgress::Done)
    }

    /// Reads every blob; the rows are checked against the selection.
    fn prepare(selection: &Selection<Blob>) -> Result<PreparedRead<BlobTable>> {
        Ok(match selection {
            Selection::All => PreparedRead::new(KeySelection::all(), SelectionPrecision::Exact),
            Selection::Empty => PreparedRead::new(KeySelection::empty(), SelectionPrecision::Exact),
            Selection::Predicates(_) => {
                PreparedRead::new(KeySelection::all(), SelectionPrecision::Inexact)
            }
        })
    }

    fn materialize(
        (key, value): <Self::Table as Table>::Record<'_>,
        emit: &mut impl for<'a> FnMut(BlobView<'a>) -> ControlFlow<Result<()>>,
    ) -> ControlFlow<Result<()>> {
        let BlobKey { blob_id } = break_on_err(key.decode_all())?;
        let (header, content) = break_on_err(BlobHeader::decode(value))?;
        emit(BlobView {
            id: blob_id,
            kind: header.kind(),
            ref_count: header.ref_count(),
            content,
        })
    }
}

#[cfg(test)]
mod tests {
    use restate_clock::RoughTimestamp;
    use restate_types::blob::BlobKind;

    use crate::keys::{EncodeTableKey, FixedLengthTableKey};

    use super::*;

    /// Received blob keys are checked before anything decodes them: a malformed
    /// key is an error, never a panic, and a valid one names its ID's partition key.
    #[test]
    fn received_blob_keys_are_checked_before_decoding() {
        let id = BlobId::new(BlobKind::Journal, RoughTimestamp::new(1_000), 4242, [9; 14]);
        let key = BlobKey { blob_id: id }.to_bytes();
        assert_eq!(BlobTable::check_key(&key).unwrap(), 4242);
        assert_eq!(BlobTable::key(&id).unwrap().serialized_length(), key.len());

        let mut wrong_kind = key;
        wrong_kind[..KeyKind::SERIALIZED_LENGTH].copy_from_slice(KeyKind::Lock.as_bytes());
        // An ID's first byte is its blob kind, the next four its second.
        let mut unknown_blob_kind = key;
        unknown_blob_kind[KeyKind::SERIALIZED_LENGTH] = 0xff;
        let mut out_of_range = key;
        out_of_range[KeyKind::SERIALIZED_LENGTH + 1..][..4].fill(0xff);
        for (case, bytes) in [
            ("another key kind", &wrong_kind[..]),
            ("no ID", &key[..KeyKind::SERIALIZED_LENGTH]),
            ("truncated ID", &key[..key.len() - 1]),
            ("trailing byte", &[&key[..], &[0]].concat()),
            ("unknown blob kind", &unknown_blob_kind[..]),
            ("second out of range", &out_of_range[..]),
        ] {
            assert!(BlobTable::check_key(bytes).is_err(), "{case}");
        }
    }
}
