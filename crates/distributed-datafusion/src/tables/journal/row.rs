// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Journal rows, preserving V1's conversion. Undecodable derived values are logged
//! and left NULL rather than failing the query.

use std::fmt::{self, Display};

use bytes::Bytes;

use restate_partition_store::blob_table::BlobReader;
use restate_service_protocol::codec::ProtobufRawEntryCodec;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::Result;
use restate_storage_api::journal_table::JournalEntry;
use restate_storage_api::journal_table_v2::StoredUnhydratedRawEntry;
use restate_storage_query_api::tables::journal::{JournalColumn, JournalRow, JournalRowWriter};
use restate_types::blob::BlobId;
use restate_types::identifiers::{
    InvocationId, JournalEntryId, WithInvocationId, WithPartitionKey,
};
use restate_types::journal::enriched::EnrichedEntryHeader;
use restate_types::journal::{
    self, CompletePromiseEntry, Entry, GetPromiseEntry, PeekPromiseEntry,
};
use restate_types::journal_v2::{self, CommandMetadata, Decoder, EntryMetadata};
use restate_types::storage::StoredRawEntry;
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ToReString;

fn log_corruption(id: &InvocationId, field: &str, error: impl Display) {
    tracing::error!(
        error = %error,
        "Cannot convert field '{field}' for 'sys_journal' table with row key {id:?}. This might indicate a data corruption problem."
    );
}

/// The columns a prefilter checks before an entry's row is built
/// ([`PREFILTER_COLUMNS`]), with the key's: those the stored entry holds outside
/// its content. [`write_v1`] and [`write_v2`] write them from here, and
/// [`Header::row`] puts the same values in the native row a prefilter checks, so
/// the two can't disagree.
pub(super) struct Header {
    id: JournalEntryId,
    version: u32,
    entry_type: EntryTypeName,
    completed: Option<bool>,
    appended_at: Option<MillisSinceEpoch>,
    raw_length: Option<u64>,
    content_blob_id: Option<BlobId>,
}

/// The columns of [`Header`], but the key's, whose conditions the read's
/// request applies already.
pub(super) const PREFILTER_COLUMNS: &[JournalColumn] = &[
    JournalColumn::Version,
    JournalColumn::EntryType,
    JournalColumn::Completed,
    JournalColumn::AppendedAt,
    JournalColumn::RawLength,
    JournalColumn::ContentBlobId,
];

impl Header {
    /// An entry of service protocol versions below 4.
    pub(super) fn v1(id: JournalEntryId, entry: &JournalEntry) -> Self {
        let (entry_type, completed) = match entry {
            JournalEntry::Entry(entry) => (
                EntryTypeName::V1(entry.header().as_entry_type()),
                entry.header().is_completed(),
            ),
            JournalEntry::Completion(_) => (EntryTypeName::Completion, Some(true)),
        };
        Self {
            id,
            version: 1,
            entry_type,
            completed,
            appended_at: None,
            raw_length: None,
            content_blob_id: None,
        }
    }

    /// An entry of service protocol version 4 and later, whose content may be
    /// in a blob.
    pub(super) fn v2(
        id: JournalEntryId,
        entry: &Result<StoredRawEntry, Box<StoredUnhydratedRawEntry>>,
    ) -> Self {
        let (entry_type, appended_at, raw_length, content_blob_id) = match entry {
            Ok(entry) => (
                entry.ty(),
                entry.header.append_time,
                entry.inner.serialized_length(),
                None,
            ),
            Err(entry) => (
                entry.ty(),
                entry.header().append_time,
                entry.content_len(),
                entry.content_blob().map(|blob| blob.id),
            ),
        };
        Self {
            id,
            version: 2,
            entry_type: EntryTypeName::V2(entry_type),
            completed: None,
            appended_at: Some(appended_at),
            raw_length: Some(raw_length as u64),
            content_blob_id,
        }
    }

    fn write(&self, row: &mut JournalRowWriter<'_>) {
        row.version(self.version);
        row.partition_key(self.id.partition_key());
        if row.is_id_defined() {
            row.fmt_id(self.id.invocation_id());
        }
        row.index(self.id.journal_index());
        if row.is_entry_type_defined() {
            row.fmt_entry_type(self.entry_type);
        }
        row.completed(self.completed);
        row.appended_at(self.appended_at.map(|at| at.as_u64() as i64));
        row.raw_length(self.raw_length);
        if let Some(blob) = self.content_blob_id
            && row.is_content_blob_id_defined()
        {
            row.fmt_content_blob_id(blob);
        }
    }

    /// The native row of the entry, with the content's columns left NULL: no
    /// prefilter reads them.
    pub(super) fn row(&self) -> JournalRow {
        JournalRow {
            partition_key: self.id.partition_key(),
            id: self.id.invocation_id(),
            index: self.id.journal_index(),
            version: self.version,
            entry_type: self.entry_type.to_restring(),
            completed: self.completed,
            appended_at: self.appended_at,
            raw_length: self.raw_length,
            content_blob_id: self.content_blob_id,
            name: None,
            invoked_id: None,
            invoked_target: None,
            sleep_wakeup_at: None,
            promise_name: None,
            raw: None,
            entry_json: None,
            entry_lite_json: None,
        }
    }
}

/// An entry's type, as `entry_type` shows it.
#[derive(Clone, Copy)]
enum EntryTypeName {
    V1(journal::EntryType),
    /// A V1 completion, stored as an entry of its own.
    Completion,
    V2(journal_v2::EntryType),
}

impl Display for EntryTypeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V1(entry_type) => entry_type.fmt(f),
            Self::Completion => f.write_str("CompletionResult"),
            Self::V2(entry_type) => entry_type.fmt(f),
        }
    }
}

/// An entry of service protocol versions below 4.
pub(super) fn write_v1(row: &mut JournalRowWriter<'_>, id: JournalEntryId, entry: &JournalEntry) {
    Header::v1(id, entry).write(row);
    let invocation_id = id.invocation_id();
    let JournalEntry::Entry(entry) = entry else {
        return;
    };
    if row.is_name_defined() {
        match entry.deserialize_name::<ProtobufRawEntryCodec>() {
            Ok(Some(name)) => row.name(name),
            Ok(None) => {}
            Err(error) => log_corruption(&invocation_id, "name", error),
        }
    }
    if row.is_raw_defined() {
        row.raw(entry.serialized_entry().as_ref());
    }
    match entry.header() {
        EnrichedEntryHeader::Call {
            enrichment_result: Some(enrichment_result),
            ..
        }
        | EnrichedEntryHeader::OneWayCall {
            enrichment_result, ..
        } => {
            if row.is_invoked_id_defined() {
                row.fmt_invoked_id(enrichment_result.invocation_id);
            }
            if row.is_invoked_target_defined() {
                row.fmt_invoked_target(&enrichment_result.invocation_target);
            }
        }
        EnrichedEntryHeader::GetPromise { .. }
        | EnrichedEntryHeader::PeekPromise { .. }
        | EnrichedEntryHeader::CompletePromise { .. }
            if row.is_promise_name_defined() =>
        {
            match entry.deserialize_entry_ref::<ProtobufRawEntryCodec>() {
                Ok(Entry::GetPromise(GetPromiseEntry { key, .. }))
                | Ok(Entry::PeekPromise(PeekPromiseEntry { key, .. }))
                | Ok(Entry::CompletePromise(CompletePromiseEntry { key, .. })) => {
                    row.promise_name(key)
                }
                Ok(_) => log_corruption(
                    &invocation_id,
                    "promise_name",
                    "The entry should be a GetPromise, PeekPromise or CompletePromise entry",
                ),
                Err(error) => log_corruption(&invocation_id, "promise_name", error),
            }
        }
        EnrichedEntryHeader::Sleep { .. } if row.is_sleep_wakeup_at_defined() => {
            match entry.deserialize_entry_ref::<ProtobufRawEntryCodec>() {
                Ok(Entry::Sleep(entry)) => row.sleep_wakeup_at(entry.wake_up_time as i64),
                Ok(_) => log_corruption(
                    &invocation_id,
                    "sleep_wakeup",
                    "The entry should be a Sleep entry",
                ),
                Err(error) => log_corruption(&invocation_id, "sleep_wakeup", error),
            }
        }
        _ => {}
    }
}

/// An entry of service protocol version 4 and later. `entry` is the stored entry,
/// or, if its content is in a blob, the entry without it: `blobs` then reads the
/// content, only if a column derived from it is projected. A missing blob leaves
/// those columns NULL; failing to read it fails the row.
pub(super) fn write_v2(
    row: &mut JournalRowWriter<'_>,
    id: JournalEntryId,
    entry: &Result<StoredRawEntry, Box<StoredUnhydratedRawEntry>>,
    blobs: BlobReader<'_>,
) -> Result<()> {
    Header::v2(id, entry).write(row);
    let entry = match entry {
        Ok(entry) => entry,
        Err(entry) => {
            let Some(blob) = entry.content_blob() else {
                return Ok(());
            };
            if !(row.is_raw_defined()
                || row.is_entry_lite_json_defined()
                || row.is_entry_json_defined()
                || row.is_name_defined())
            {
                return Ok(());
            }
            match blobs.read(blob.id, |content| content.map(Bytes::copy_from_slice))? {
                Some(content) => {
                    write_content(row, id, &entry.as_ref().clone().hydrate_with(content))
                }
                None => log_corruption(&id.invocation_id(), "content_blob", "blob not found"),
            }
            return Ok(());
        }
    };
    write_content(row, id, entry);
    Ok(())
}

/// The columns derived from an entry's content: `raw`, and those decoding it. As
/// in V1, an undecodable entry leaves its remaining derived columns NULL.
fn write_content(row: &mut JournalRowWriter<'_>, id: JournalEntryId, entry: &StoredRawEntry) {
    let invocation_id = id.invocation_id();
    if row.is_raw_defined() {
        row.raw(entry.inner.serialized_content().as_ref());
    }
    if row.is_entry_lite_json_defined() {
        let Ok(entry_lite) = ServiceProtocolV4Codec::decode_entry_lite(&entry.inner) else {
            log_corruption(&invocation_id, "entry", "The entry should decode correctly");
            return;
        };
        let Ok(json) = serde_json::to_string(&entry_lite) else {
            log_corruption(&invocation_id, "entry", "The entry should decode correctly");
            return;
        };
        row.entry_lite_json(json);
    }
    if row.is_entry_json_defined() || row.is_name_defined() {
        let Ok(decoded) = entry.decode::<ServiceProtocolV4Codec, journal_v2::Entry>() else {
            log_corruption(&invocation_id, "entry", "The entry should decode correctly");
            return;
        };
        if row.is_entry_json_defined()
            && let Ok(json) = serde_json::to_string(&decoded)
        {
            row.entry_json(json);
        }
        if row.is_name_defined()
            && let journal_v2::Entry::Command(command) = decoded
        {
            row.name(command.name());
        }
    }
}
