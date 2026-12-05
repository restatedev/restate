// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Query reads of records that keep a value in a blob, such as a journal entry
//! of a large output. The binding reading them gets, with each record, a reader
//! of the blobs of the snapshot the record was read from ([`BlobReader`]), and
//! reads a blob only for the columns that show its value:
//!
//! ```text
//! SELECT index, content_blob_id FROM sys_journal   no column shows the content: no blob read
//! SELECT index, raw FROM sys_journal               one blob read per entry stored in a blob
//! ```
//!
//! A table opts in by reading [`WithBlobs<T>`] instead of its physical table
//! `T`: scans and key lookups find the same records as they do in `T`.
//!
//! Each blob is a point read. A blob's key starts with the blob's kind and
//! creation second, not its partition key, so the records of a table don't
//! reference blobs in key order, and an iterator over the blobs would have to
//! seek for each one, without the bloom filters a point read uses.

use std::marker::PhantomData;
use std::sync::Arc;

use restate_storage_api::{Result, StorageError};
use restate_storage_query_api::ordering::{NativeOrder, OrderFunction};
use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, RecordsOf, Table};
use restate_types::blob::BlobId;

use crate::ReadSnapshot;
use crate::keys::KeyDecoder;
use crate::keys::selection::KeySelection;
use crate::lookup::{KeyedTable, LookupCursor, LookupKeys, LookupTable};
use crate::table::{PhysicalTable, TableCursor};

/// The records of physical table `T`, each with a reader of the blobs of the
/// snapshot it was read from.
pub struct WithBlobs<T>(PhantomData<fn() -> T>);

impl<T: PhysicalTable> Table for WithBlobs<T> {
    type Record<'a> = (KeyDecoder<'a, T::Key>, &'a [u8], BlobReader<'a>);
    type Scan = KeySelection<T::Key>;
    const NATIVE_ORDERS: &'static [NativeOrder] = T::NATIVE_ORDERS;

    fn order_key<R>(
        (key, value, _): &Self::Record<'_>,
        function: OrderFunction,
        with: impl FnOnce(&[u8]) -> R,
    ) -> Option<R> {
        T::order_key(&(*key, *value), function, with)
    }
}

impl<T: LookupTable> KeyedTable for WithBlobs<T> {
    type Keys = T;
}

/// Reads blobs from the snapshot a record was read from, on the read's IO
/// worker. A blob the record references is live in that snapshot.
#[derive(Clone, Copy)]
pub struct BlobReader<'a>(&'a ReadSnapshot);

impl BlobReader<'_> {
    /// Lends the payload of blob `id` to `f`: `None` if the snapshot has no such
    /// blob, or only a released one.
    pub fn read<R>(&self, id: BlobId, f: impl FnOnce(Option<&[u8]>) -> R) -> Result<R> {
        self.0.map_blob_payload_blocking(id, f)
    }
}

/// A cursor of `T`'s records lending each a [`BlobReader`].
pub struct BlobCursor<C>(C);

impl<T: PhysicalTable> CursorScan<WithBlobs<T>> for ReadSnapshot {
    type Cursor = BlobCursor<TableCursor<T>>;

    fn scan_cursor(&self, request: Arc<KeySelection<T::Key>>) -> Result<Self::Cursor> {
        <Self as CursorScan<T>>::scan_cursor(self, request).map(BlobCursor)
    }
}

impl<T: PhysicalTable> ReadCursor<WithBlobs<T>> for BlobCursor<TableCursor<T>> {
    fn advance(&mut self) -> Result<CursorStep> {
        self.0.advance()
    }

    fn current(&self) -> Result<<WithBlobs<T> as Table>::Record<'_>> {
        let (key, value) = self.0.current()?;
        Ok((key, value, reader(self.0.snapshot())?))
    }
}

impl<T: LookupTable> CursorScan<RecordsOf<WithBlobs<T>, LookupKeys<T>>> for ReadSnapshot {
    type Cursor = BlobCursor<LookupCursor<T>>;

    fn scan_cursor(&self, request: Arc<LookupKeys<T>>) -> Result<Self::Cursor> {
        <Self as CursorScan<RecordsOf<T, LookupKeys<T>>>>::scan_cursor(self, request)
            .map(BlobCursor)
    }
}

impl<T: LookupTable> ReadCursor<RecordsOf<WithBlobs<T>, LookupKeys<T>>>
    for BlobCursor<LookupCursor<T>>
{
    fn advance(&mut self) -> Result<CursorStep> {
        self.0.advance()
    }

    fn current(&self) -> Result<<WithBlobs<T> as Table>::Record<'_>> {
        let (key, value) = self.0.current()?;
        Ok((key, value, reader(self.0.snapshot())?))
    }
}

/// The reader of a positioned cursor's snapshot.
fn reader(snapshot: Option<&ReadSnapshot>) -> Result<BlobReader<'_>> {
    snapshot
        .map(BlobReader)
        .ok_or(StorageError::DataIntegrityError)
}
