// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Per-scope counters of the entries that enter the partition's vqueues and of
//! those that end (`restate_storage_api::vqueue_table::ScopeCounter`).
//!
//! Unlike the statistics in [`crate::stats`], these counters are partition
//! state: the state machine writes them in the same batch as the entries, on
//! every replica, so they are part of snapshots, move with their partition keys
//! and are never rebuilt.
//!
//! A key is `kind | partition key | scope | l1 | l2 | service | handler | entry
//! kind`. The partition key is the entry's, which for a scoped entry is its
//! scope's hash, so a scope's counters are contiguous. Strings are
//! length-delimited and optional strings carry a presence tag, so the key is
//! prefix-free but not ordered by its logical fields.
//!
//! A value is a sparse list of `(tag, big-endian u64)` records, nonzero and in
//! increasing tag order. A write never reads the value: it merges a one-record
//! operand that adds one to a counter. Merging sums records by tag, including
//! tags this version doesn't know, so a counter added later survives a merge by
//! an older binary. The counts never decrease, and nothing deletes them.

mod binding;

use bytes::{Buf, BufMut};
use rocksdb::MergeOperands;
use smallvec::SmallVec;
use tracing::error;

use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKind, EntryOrigin, ScopeCounter, ScopeCounts,
};
use restate_types::ServiceName;
use restate_types::identifiers::PartitionKey;
use restate_types::vqueues::EntryTargetRef;
use restate_util_string::ReString;

use crate::TableKind::ScopeCounters;
use crate::keys::{KeyKind, OptionalString, define_table_key};
use crate::{PartitionStoreTransaction, Result, StorageRead};

pub use binding::{ScopeCountersBinding, ScopeCountersTable};

define_table_key!(
    ScopeCounters,
    KeyKind::ScopeCounters,
    ScopeCountersKey (
        partition_key: PartitionKey,
        scope: ReString,
        l1: Option<ReString> => OptionalString,
        l2: Option<ReString> => OptionalString,
        service_name: ServiceName,
        handler: Option<ReString> => OptionalString,
        kind: u8,
    )
);

/// The borrowed fields of a key, for writes that don't own them.
struct KeyRef<'a> {
    partition_key: PartitionKey,
    scope: &'a str,
    l1: Option<&'a str>,
    l2: Option<&'a str>,
    service_name: &'a str,
    handler: Option<&'a str>,
    kind: EntryKind,
}

impl KeyRef<'_> {
    fn serialized_length(&self) -> usize {
        let delimited =
            |value: &str| prost::encoding::encoded_len_varint(value.len() as u64) + value.len();
        let optional = |value: Option<&str>| 1 + value.map_or(0, delimited);
        KeyKind::SERIALIZED_LENGTH
            + size_of::<PartitionKey>()
            + delimited(self.scope)
            + optional(self.l1)
            + optional(self.l2)
            + delimited(self.service_name)
            + optional(self.handler)
            + size_of::<u8>()
    }

    /// Writes the bytes [`ScopeCountersKey`] writes for the same fields.
    fn serialize_to<B: BufMut>(&self, target: &mut B) {
        let delimited = |value: &str, target: &mut B| {
            prost::encoding::encode_varint(value.len() as u64, target);
            target.put_slice(value.as_bytes());
        };
        let optional = |value: Option<&str>, target: &mut B| match value {
            Some(value) => {
                target.put_u8(1);
                delimited(value, target);
            }
            None => target.put_u8(0),
        };
        KeyKind::ScopeCounters.serialize(target);
        target.put_u64(self.partition_key);
        delimited(self.scope, target);
        optional(self.l1, target);
        optional(self.l2, target);
        delimited(self.service_name, target);
        optional(self.handler, target);
        target.put_u8(self.kind as u8);
    }
}

/// Adds one to `counter` of a scoped entry; an unscoped entry doesn't count.
pub(crate) fn count(
    storage: &mut PartitionStoreTransaction<'_>,
    context: &EntryContext<'_>,
    kind: EntryKind,
    counter: ScopeCounter,
) {
    add(
        storage,
        context.qid.partition_key(),
        context.target,
        context.origin,
        kind,
        &[(counter, 1)],
    );
}

pub(crate) fn count_journal_entry(
    storage: &mut PartitionStoreTransaction<'_>,
    partition_key: PartitionKey,
    target: &EntryTargetRef<'_>,
    origin: EntryOrigin<'_>,
    bytes: u64,
) {
    add(
        storage,
        partition_key,
        target,
        origin,
        EntryKind::Invocation,
        &[
            (ScopeCounter::JournalEntries, 1),
            (ScopeCounter::JournalBytes, bytes),
        ],
    );
}

/// Merges one operand that adds each count to its counter, if the target is scoped.
fn add(
    storage: &mut PartitionStoreTransaction<'_>,
    partition_key: PartitionKey,
    target: &EntryTargetRef<'_>,
    origin: EntryOrigin<'_>,
    kind: EntryKind,
    counts: &[(ScopeCounter, u64)],
) {
    let Some(scope) = target.scope() else {
        return;
    };
    let limit_key = origin.limit_key;
    let key = KeyRef {
        partition_key,
        scope,
        l1: limit_key.level1().map(|l1| l1.as_str()),
        l2: limit_key.level2().map(|l2| l2.as_str()),
        service_name: target.service(),
        handler: target.handler(),
        kind,
    };
    let key = {
        let buffer = storage.cleared_key_buffer_mut(key.serialized_length());
        key.serialize_to(buffer);
        buffer.split()
    };
    let mut operand = [0; 2 * RECORD_LEN];
    let mut writer = &mut operand[..];
    for &(counter, count) in counts {
        writer.put_u8(counter as u8);
        writer.put_u64(count);
    }
    let len = counts.len() * RECORD_LEN;
    storage.raw_merge_cf(KeyKind::ScopeCounters, key, &operand[..len]);
}

impl crate::PartitionStore {
    /// The counts stored under `key`; zero if there are none.
    pub fn get_scope_counts(&mut self, key: &ScopeCountersKey) -> Result<ScopeCounts> {
        self.get_kv_raw(key.clone(), |_, value| {
            value.map_or(Ok(ScopeCounts::default()), decode_counts)
        })
    }
}

/// A tag and a big-endian count.
const RECORD_LEN: usize = size_of::<u8>() + size_of::<u64>();

/// The counts of a value, by tag, in increasing tag order.
type Records = SmallVec<[(u8, u64); 7]>;

/// Decodes a value or an operand: whole records, any order, repeated tags.
fn decode_records(mut bytes: &[u8], into: &mut Records) -> Result<()> {
    if !bytes.len().is_multiple_of(RECORD_LEN) {
        return Err(StorageError::DataIntegrityError);
    }
    while bytes.has_remaining() {
        let tag = bytes.get_u8();
        let count = bytes.get_u64();
        match into.binary_search_by_key(&tag, |(tag, _)| *tag) {
            Ok(index) => into[index].1 = into[index].1.saturating_add(count),
            Err(index) => into.insert(index, (tag, count)),
        }
    }
    Ok(())
}

fn encode_records(records: &Records) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(records.len() * RECORD_LEN);
    for &(tag, count) in records.iter().filter(|(_, count)| *count != 0) {
        bytes.put_u8(tag);
        bytes.put_u64(count);
    }
    bytes
}

fn sum<'a>(values: impl IntoIterator<Item = &'a [u8]>) -> Result<Vec<u8>> {
    let mut records = Records::new();
    for value in values {
        decode_records(value, &mut records)?;
    }
    Ok(encode_records(&records))
}

pub(crate) fn full_merge(existing: Option<&[u8]>, operands: &MergeOperands) -> Option<Vec<u8>> {
    sum(existing.into_iter().chain(operands))
        .inspect_err(|err| error!(%err, "failed to merge scope counters"))
        .ok()
}

pub(crate) fn partial_merge(operands: &MergeOperands) -> Option<Vec<u8>> {
    sum(operands)
        .inspect_err(|err| error!(%err, "failed to partially merge scope counters"))
        .ok()
}

/// The counters of a stored value; tags this version doesn't know are ignored.
pub fn decode_counts(value: &[u8]) -> Result<ScopeCounts> {
    let mut records = Records::new();
    decode_records(value, &mut records)?;
    let mut counts = ScopeCounts::default();
    for (tag, count) in records {
        if let Some(counter) = ScopeCounter::from_repr(tag) {
            *counts.get_mut(counter) = count;
        }
    }
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use restate_types::vqueues::EntryKind;

    use crate::keys::{DecodeTableKey, EncodeTableKey, KeyKind};

    use super::*;

    fn operand(counter: ScopeCounter, count: u64) -> Vec<u8> {
        let mut bytes = vec![counter as u8];
        bytes.put_u64(count);
        bytes
    }

    #[test]
    fn borrowed_keys_encode_like_owned_keys_and_values_merge_by_tag() {
        for (l1, l2, handler) in [
            (None, None, Some("run")),
            (Some("tenant-a"), None, Some("run")),
            (Some("tenant-a"), Some("eu"), None),
        ] {
            let borrowed = KeyRef {
                partition_key: 42,
                scope: "scope-1",
                l1,
                l2,
                service_name: "Greeter",
                handler,
                kind: EntryKind::Invocation,
            };
            let mut encoded = Vec::new();
            borrowed.serialize_to(&mut encoded);
            assert_eq!(encoded.len(), borrowed.serialized_length());
            let owned = ScopeCountersKey {
                partition_key: 42,
                scope: "scope-1".into(),
                l1: l1.map(ReString::from),
                l2: l2.map(ReString::from),
                service_name: ServiceName::new("Greeter"),
                handler: handler.map(ReString::from),
                kind: EntryKind::Invocation as u8,
            };
            let mut owned_bytes = Vec::new();
            owned.serialize_to(&mut owned_bytes);
            assert_eq!(encoded, owned_bytes);
            assert_eq!(
                ScopeCountersKey::deserialize_from(&mut encoded.as_slice()).unwrap(),
                owned
            );
            assert_eq!(&encoded[..2], KeyKind::ScopeCounters.as_bytes());
        }

        // Partial and full merges sum by tag in any grouping, keep a tag this
        // version doesn't know, and drop nothing that is nonzero.
        let unknown = {
            let mut bytes = vec![200];
            bytes.put_u64(7);
            bytes
        };
        let admitted = operand(ScopeCounter::Admitted, 1);
        let killed = operand(ScopeCounter::Killed, 1);
        let partial = sum([admitted.as_slice(), killed.as_slice(), admitted.as_slice()]).unwrap();
        let stored = sum([unknown.as_slice(), admitted.as_slice()]).unwrap();
        let merged = sum([stored.as_slice(), partial.as_slice()]).unwrap();
        assert_eq!(
            merged,
            sum([
                unknown.as_slice(),
                admitted.as_slice(),
                admitted.as_slice(),
                killed.as_slice(),
                admitted.as_slice(),
            ])
            .unwrap()
        );
        assert_eq!(
            decode_counts(&merged).unwrap(),
            ScopeCounts {
                admitted: 3,
                killed: 1,
                ..Default::default()
            }
        );
        // Records are canonical: one per tag, in tag order.
        assert_eq!(merged.len(), 3 * RECORD_LEN);
        assert_eq!(
            merged.chunks(RECORD_LEN).map(|r| r[0]).collect::<Vec<_>>(),
            [1, 4, 200]
        );
        assert!(sum([&merged[..merged.len() - 1]]).is_err());
    }
}
