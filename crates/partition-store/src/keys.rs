// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! # Keys in the partition store
//!
//! Every key starts with a two-byte [`KeyKind`] that names the table the key
//! belongs to, so one column family can hold many tables. Most tables then put
//! the partition key and their own fields after it; this is the common table-key
//! layout:
//!
//! ```text
//! | kind (2) | partition key (8) | field | field | … |
//! ```
//!
//! Some tables use a layout of their own. Statistics, for example, start with a
//! compact header that carries the partition ID rather than a partition key
//! (`stats::AggregateKeyPrefix`), and so do the registry's records
//! (`registry::records::RecordKey`). The key kind always comes first.
//!
//! RocksDB sorts keys by their bytes, so how each field is encoded decides the
//! order a scan sees and which lookups are possible. There are two ways to encode
//! fields here, and this module holds both.
//!
//! ## 1. Table keys: `define_table_key!`
//!
//! Most tables declare their key with [`define_table_key!`]. It generates the key
//! struct, a builder for prefixes, and the [`EncodeTableKey`], [`DecodeTableKey`]
//! and [`EncodeTableKeyPrefix`] implementations. Each field keeps the encoding the
//! table has always used, through the crate-private [`KeyEncode`] and
//! [`KeyDecode`] traits: integers as big-endian, strings as a varint length
//! followed by the bytes. These keys support point lookups and scans of a prefix
//! of leading fields. They are **not ordered across all fields**: a
//! length-prefixed string sorts `"b"` before `"aa"`, because the lengths `1` and
//! `2` are compared first. Never change an existing table key's encoding; the
//! bytes are on disk.
//!
//! ## 2. Field codecs: `FieldCodec` and friends
//!
//! A **field codec** is a type that says exactly how one field is laid out and
//! what that layout promises. An ordered codec makes byte comparison of its
//! encodings follow the order the codec defines, so concatenating such fields
//! produces an **ordered**, also called **mem-comparable**, key. A planner
//! translates a query's supported predicates into that order before choosing
//! scan bounds. The codecs live in [`codecs`]; writers that build keys and
//! planners that choose scan bounds share them.
//!
//! For example, encoding `(stage, service_name, transitioned_at descending,
//! entry_id)` with `StageRankCodec`, `ServiceNameCodec`,
//! `ReverseUniqueTimestampCodec` and `CanonicalEntryIdCodec` yields keys that a
//! forward scan, with the first two fields fixed, visits newest first.
//!
//! What a codec promises is graded by three traits:
//!
//! | Trait | Promise | Use it for |
//! | --- | --- | --- |
//! | [`FieldCodec`] | a byte layout with lengths, boundaries and decoding; no ordering | every codec |
//! | [`OrderedFieldCodec`] | additionally canonical (one encoding per value), prefix-free (no encoding is the start of another) and ordered bytewise in a codec-defined order | any field of an ordered key; a planner translates logical predicates into the codec's order before deriving scan bounds |
//! | [`TerminalFieldCodec`] | canonical and equality-preserving; consumes the rest of the key and need not be prefix-free; no ordering | the last field only, such as a raw lock name, where only equality and membership predicates apply |
//!
//! Descending order is a codec, not a flag: `ReverseU64Codec` and
//! `ReverseUniqueTimestampCodec` sort largest first. `Option<C>` is a codec too:
//! a one-byte tag, with `None` sorting first.
//!
//! ### Legacy codecs
//!
//! [`codecs::DelimitedBytesCodec`], [`codecs::OptionalScopeCodec`] and
//! [`codecs::LockNameCodec`] describe the bytes that existing table keys already
//! write, so that scan planning can work over them *without changing the format*.
//! The first two are prefix-free and canonical, but not in logical order, so over
//! them a selection can turn equality and membership into key lookups, while
//! ranges and string prefixes stay as filters applied after the scan.
//! `LockNameCodec` is different: a raw lock name is not prefix-free (`Cart/a`
//! starts `Cart/ab`), so it is a terminal codec that consumes the rest of the
//! key and supports equality and membership only.
//!
//! ## Which to reach for
//!
//! | You want to… | Use |
//! | --- | --- |
//! | add a table with point lookups and prefix scans | [`define_table_key!`] |
//! | read or write a table key, or a scan prefix | [`EncodeTableKey`], [`DecodeTableKey`], [`EncodeTableKeyPrefix`]; [`FixedLengthTableKey::to_bytes`] for keys of fixed size |
//! | encode a field of an ordered key | a [`codecs`] type implementing [`OrderedFieldCodec`] |
//! | decode fields one at a time without copying | [`FieldDecoder`], which borrows one field and decodes it on demand |
//! | plan scans over an existing table's keys | the legacy codecs |
//! | add a new codec | implement [`FieldCodec`]; add [`OrderedFieldCodec`] only if the ordering contract holds; keep enum codes stable and leave gaps for future variants |
//!
//! ## Existing non-ordered table layouts
//!
//! These active table-key layouts are **not ordered across all logical fields**:
//!
//! | Key kind | Fields preventing logical field ordering |
//! | --- | --- |
//! | [`State`](KeyKind::State) | Length-prefixed `service_name`, `service_key`, and `state_key`. |
//! | [`ScopedState`](KeyKind::ScopedState) | Legacy optional `scope`, plus length-prefixed `service_name`, `service_key`, and `state_key`. |
//! | [`Promise`](KeyKind::Promise) | Length-prefixed `service_name`, `service_key`, and `key`. |
//! | [`ScopedPromise`](KeyKind::ScopedPromise) | Legacy optional `scope`, plus length-prefixed `service_name`, `service_key`, and `key`. |
//! | [`Inbox`](KeyKind::Inbox) | Length-prefixed `service_name` and `service_key`. |
//! | [`ServiceStatus`](KeyKind::ServiceStatus) | Length-prefixed `service_name` and `service_key`. |
//! | [`Deduplication`](KeyKind::Deduplication) | The `ProducerId::Other` variant contains a length-prefixed string. |
//! | [`Lock`](KeyKind::Lock) | The optional scope uses legacy tags and a length-prefixed name; the raw lock name is suffix-only. |
//!
//! Their exact-key lookups and table-specific scans still work. In particular,
//! partition-key prefixes remain ordered, and inbox sequence numbers are ordered
//! within a fixed service identity. These local properties do not make the entire
//! layout suitable for generic ordered-field filters.
//!
//! Conversely, `define_table_key!` does not imply that a layout is unordered:
//! [`Outbox`](KeyKind::Outbox), for example, uses ordered fixed-width integer fields.
//! Also distinguish suffix-only ordering from composable field encoding:
//! [`JournalV2NotificationIdToNotificationIndex`](KeyKind::JournalV2NotificationIdToNotificationIndex)
//! stores named signals as raw trailing bytes. Names compare lexicographically at
//! the end of that key, but this representation is not prefix-free and cannot be
//! followed by another field. Neither macro choice nor a shared value type alone
//! certifies a legacy layout for the ordered-field machinery.
//!
//! ## Ordered keys and their payload
//!
//! An ordered key is a fixed **header**, the physical identity of the key (its
//! kind, partition, index, …), followed by a **payload** of concatenated fields,
//! each encoded with its [`FieldCodec`]. [`header::KeySchema`] declares the header
//! and the scope a read covers; the generated [`KeyEncode`] writes only the
//! payload, and prefix builders write the header followed by the leading fields
//! the caller supplies.
//!
//! ## Field ordering and NULLs
//!
//! Within a fixed physical identity, ordered fields compare lexicographically by
//! their encoded bytes, in physical declaration order. For example, a nullable
//! string followed by a descending integer (`Option<&str>`, `Reverse<u64>`) produces
//! this ascending byte order:
//!
//! ```text
//! (None,       Reverse(0))
//! (Some(""),   Reverse(0))
//! (Some("a"),  Reverse(9))
//! (Some("a"),  Reverse(2))
//! (Some("aa"), Reverse(0))
//! ```
//!
//! `Option<C>` wraps codec `C` with a presence tag: `[0]` for `None`, or `[1]` followed by the
//! complete inner encoding for `Some`. NULLs therefore sort before all values,
//! even when the inner codec is descending. The tag preserves prefix-freedom:
//! no **complete field encoding** is a proper prefix of another for the same codec.
//! Sharing a tag prefix is allowed. See [`OrderedFieldCodec`] for the contract
//! and an executable example, including strings where one is a prefix of another.
//!
//! ## Decoding and selection
//!
//! [`KeyDecoder`] decodes an ordered payload after the header has been checked and
//! removed, into owned values or borrowed [`FieldDecoder`] views, so a reader
//! materializes only the fields it needs. Taking a view checks the field's encoded
//! boundary; value checks happen when the field is decoded. Legacy full-key codecs
//! may keep the header.
//!
//! A [`selection`] binds a logical selection's clauses to these fields, prepares
//! encoded comparisons and derives the enclosing scan interval; its cursor then
//! checks each visited key and seeks forward across rejected groups of keys. Field
//! declaration order determines key order, whatever the order of the logical
//! clauses.

// Allow deprecated KeyKind variants - needed because derive macros (EnumIter, VariantArray)
// generate code that references all variants including deprecated ones.
#![allow(deprecated)]

mod codec;
mod fields;
pub mod header;
mod index;
mod key_decoder;
mod legacy_codec;
pub(crate) mod macros;
mod ordered_key_codec;
pub(crate) mod predicate;
pub mod selection;

// Re-exports
pub use codec::{
    EncodedOption, FieldCodec, FieldDecoder, IntoFieldRef, OrderedFieldCodec, TerminalFieldCodec,
};

/// Physical representations selected explicitly by ordered-key schemas.
pub mod codecs {
    pub use super::fields::{ServiceNameCodec, StringCodec, U8Codec, U32Codec, U64Codec};
    pub use super::legacy_codec::{DelimitedBytesCodec, LockNameCodec, OptionalScopeCodec};
    pub use super::ordered_key_codec::{
        CanonicalEntryIdCodec, DeploymentAssignmentCodec, EntryIdCodec, EntryKindCodec,
        InvocationUuidCodec, RestateEpochMillisCodec, ReverseBoolCodec, ReverseRoughTimestampCodec,
        ReverseU64Codec, ReverseUniqueTimestampCodec, RoughTimestampCodec, SeqCodec,
        StageRankCodec, StatusCodec, VQueueIdCodec, VQueueIdSuffixCodec,
    };
}

pub use index::{IndexKeyHeader, IndexKeyPrefix};
pub use key_decoder::KeyDecoder;

use std::mem;

use anyhow::anyhow;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use bytestring::ByteString;
use prost::encoding::encoded_len_varint;
use rocksdb::{CompactionDecision, MergeOperands};
use strum::EnumIter;
use tracing::{error, trace};

use restate_types::blob::BlobId;
use restate_types::clock::UniqueTimestamp;
use restate_types::{Scope, ServiceName};
use restate_util_string::{ReString, RestateString};

/// Every table key needs to have a key kind. This allows to multiplex different keys in the same
/// column family and to evolve a key if necessary.
///
/// # Important
/// There must exist a bijective mapping between the enum variant and its byte representation.
/// See [`KeyKind::as_bytes`] and [`KeyKind::from_bytes`].
#[derive(
    Debug,
    Copy,
    Clone,
    Eq,
    PartialEq,
    EnumIter,
    derive_more::Display,
    strum::VariantArray,
    enum_map::Enum,
)]
pub enum KeyKind {
    Deduplication,
    Fsm,
    /// Retired in v1.7 - kept to reserve the `b"ip"` byte encoding.
    #[deprecated(note = "Idempotency was retired in v1.7 and should not be used")]
    Idempotency,
    Inbox,
    /// Retired in 1.6 - kept to reserve the `b"is"` byte encoding.
    #[deprecated(note = "InvocationStatusV1 was retired in 1.6 and should not be used")]
    InvocationStatusV1,
    InvocationStatus,
    Journal,
    JournalV2,
    JournalV2NotificationIdToNotificationIndex,
    JournalV2CompletionIdToCommandIndex,
    JournalEvent,
    Outbox,
    ServiceStatus,
    State,
    /// Scoped variant of State with scope after partition_key.
    /// Supports empty scope for future migration of unscoped entries.
    ScopedState,
    Timers,
    Promise,
    /// Scoped variant of Promise with scope after partition_key.
    /// Supports empty scope for future migration of unscoped entries.
    ScopedPromise,
    // # VQueues --> owned by restate-vqueues
    //
    // todo: split this into empty and non-empty, or add the status in the key prefix
    // for instance, make this VQueueStatus (S | VQueueId)
    // or have empty_vqueues that carry the empty_since in their key prefix. Note that
    // doing so would require that we know the empty_since when we attempt to delete it
    VQueueActive,
    VQueueMeta,
    // Inbox stage management keys
    VQueueInboxStage,
    VQueueRunningStage,
    VQueueSuspendedStage,
    VQueuePausedStage,
    VQueueFinishedStage,
    // Resources' status key
    VQueueEntryStatus,
    // Input payloads stored in vqueues (e.g. state mutations, invocations, etc.)
    VQueueInput,
    // # Locks
    // locks for scoped and unscoped virtual objects and workflows
    Lock,
    // # Blob
    // stores large values (e.g. invocation outputs) separated from
    // the records referencing them
    Blob,

    /// Secondary indexes
    /// All secondary indexes are stored under a single key kind.
    SecondaryIndex,

    /// Partition-level statistics: aggregate indexes keyed by the registry's `u32`
    /// index ID (see `crate::stats`).
    Stats,
    /// Retired. A pre-release build kept statistics under this kind with a
    /// different layout. Nothing decodes, writes or deletes them: leftover keys
    /// stay as dead data, and the bytes are never reused.
    #[deprecated(note = "statistics of a pre-release build; never read or written")]
    LegacyStats,

    /// The partition's registry records: the registry, its walks and its
    /// migration jobs, one key each (see `crate::registry::records`).
    Registry,

    /// Per-scope counters of the entries that enter the partition's vqueues and
    /// of those that end (see `crate::scope_counters_table`).
    ScopeCounters,
}

impl KeyKind {
    pub const SERIALIZED_LENGTH: usize = 2;

    pub const fn exclusive_upper_bound(&self) -> [u8; Self::SERIALIZED_LENGTH] {
        let start = self.as_bytes();
        let num = u16::from_be_bytes(*start);
        let num = if num == u16::MAX {
            panic!("key kind to not saturate u16");
        } else {
            num + 1
        };
        num.to_be_bytes()
    }

    /// A once assigned byte representation to a key kind variant must never be changed! Instead,
    /// create a new variant representing a new key.
    ///
    /// # Important
    /// The following invariant must hold:
    /// ```ignore
    /// KeyKind::from_bytes(key_kind.as_bytes()) == key_kind
    /// ```
    pub const fn as_bytes(&self) -> &'static [u8; Self::SERIALIZED_LENGTH] {
        // NOTE: do not use &[0xff, 0xff] as key byte prefix, ever!
        // We should always be able to +1 the those bytes when interpreted as u16
        match self {
            KeyKind::Deduplication => b"de",
            KeyKind::Fsm => b"fs",
            KeyKind::Idempotency => b"ip",
            KeyKind::Inbox => b"ib",
            KeyKind::InvocationStatusV1 => b"is",
            KeyKind::InvocationStatus => b"iS",
            KeyKind::Journal => b"jo",
            KeyKind::JournalV2NotificationIdToNotificationIndex => b"jn",
            KeyKind::JournalV2CompletionIdToCommandIndex => b"jc",
            KeyKind::JournalV2 => b"j2",
            KeyKind::JournalEvent => b"je",
            // ** Locks ** //
            KeyKind::Lock => b"lo",

            KeyKind::Outbox => b"ob",
            KeyKind::ServiceStatus => b"ss",
            KeyKind::State => b"st",
            KeyKind::ScopedState => b"sS",
            KeyKind::Timers => b"ti",
            KeyKind::Promise => b"pr",
            KeyKind::ScopedPromise => b"sP",
            // ** VQueues ** //
            // VQueues own all keys that start with b"q".
            KeyKind::VQueueActive => b"qa",
            KeyKind::VQueueMeta => b"qm",
            // Input payloads stored for vqueue items
            KeyKind::VQueueInput => b"qi",
            // Queue Entry Status
            KeyKind::VQueueEntryStatus => b"qs",
            // Inbox stage management
            KeyKind::VQueueInboxStage => b"qI",
            KeyKind::VQueueRunningStage => b"qR",
            KeyKind::VQueueSuspendedStage => b"qS",
            KeyKind::VQueuePausedStage => b"qP",
            KeyKind::VQueueFinishedStage => b"qF",
            KeyKind::Blob => b"bl",

            // xI prefix for secondary indexes
            KeyKind::SecondaryIndex => b"xI",

            // Partition-level statistics; they are rebuilt on partition split.
            KeyKind::Stats => b"zR",
            KeyKind::LegacyStats => b"zS",

            // The registry, its walks and its migration jobs.
            KeyKind::Registry => b"rg",

            KeyKind::ScopeCounters => b"sc",
        }
    }

    /// A once assigned byte representation to a key kind variant must never be changed! Instead,
    /// create a new variant representing a new key.
    ///
    /// # Important
    /// The following invariant must hold:
    /// ```ignore
    /// KeyKind::from_bytes(key_kind.as_bytes()) == key_kind
    /// ```
    pub const fn from_bytes(bytes: &[u8; Self::SERIALIZED_LENGTH]) -> Option<Self> {
        match bytes {
            b"bl" => Some(KeyKind::Blob),
            b"de" => Some(KeyKind::Deduplication),
            b"fs" => Some(KeyKind::Fsm),
            b"ip" => Some(KeyKind::Idempotency),
            b"ib" => Some(KeyKind::Inbox),
            b"is" => Some(KeyKind::InvocationStatusV1),
            b"iS" => Some(KeyKind::InvocationStatus),
            b"jo" => Some(KeyKind::Journal),
            b"j2" => Some(KeyKind::JournalV2),
            b"je" => Some(KeyKind::JournalEvent),
            b"jn" => Some(KeyKind::JournalV2NotificationIdToNotificationIndex),
            b"jc" => Some(KeyKind::JournalV2CompletionIdToCommandIndex),
            b"lo" => Some(KeyKind::Lock),
            b"ob" => Some(KeyKind::Outbox),
            b"ss" => Some(KeyKind::ServiceStatus),
            b"st" => Some(KeyKind::State),
            b"sS" => Some(KeyKind::ScopedState),
            b"ti" => Some(KeyKind::Timers),
            b"pr" => Some(KeyKind::Promise),
            b"sP" => Some(KeyKind::ScopedPromise),
            // VQueues own all keys that start with b"q"
            b"qa" => Some(KeyKind::VQueueActive),
            b"qi" => Some(KeyKind::VQueueInput),
            b"qm" => Some(KeyKind::VQueueMeta),
            b"qs" => Some(KeyKind::VQueueEntryStatus),
            // VQueue stage management (second char is always uppercase)
            b"qI" => Some(KeyKind::VQueueInboxStage),
            b"qR" => Some(KeyKind::VQueueRunningStage),
            b"qS" => Some(KeyKind::VQueueSuspendedStage),
            b"qP" => Some(KeyKind::VQueuePausedStage),
            b"qF" => Some(KeyKind::VQueueFinishedStage),
            b"xI" => Some(KeyKind::SecondaryIndex),
            b"zR" => Some(KeyKind::Stats),
            b"zS" => Some(KeyKind::LegacyStats),
            b"rg" => Some(KeyKind::Registry),
            b"sc" => Some(KeyKind::ScopeCounters),
            _ => None,
        }
    }

    pub fn serialize<B: BufMut>(&self, buf: &mut B) {
        let bytes = self.as_bytes();
        buf.put_slice(bytes);
    }

    pub fn deserialize<B: Buf>(buf: &mut B) -> Result<Self, StorageError> {
        if buf.remaining() < KeyKind::SERIALIZED_LENGTH {
            return Err(StorageError::DataIntegrityError);
        }

        let mut bytes = [0; KeyKind::SERIALIZED_LENGTH];
        buf.copy_to_slice(&mut bytes);
        Self::from_bytes(&bytes)
            .ok_or_else(|| StorageError::Generic(anyhow::anyhow!("unknown key kind: {:x?}", bytes)))
    }

    // Rocksdb merge operator function (full merge)
    pub fn full_merge(
        key: &[u8],
        existing_val: Option<&[u8]>,
        operands: &MergeOperands,
    ) -> Option<Vec<u8>> {
        let mut kind_buf = key;
        let kind = match KeyKind::deserialize(&mut kind_buf) {
            Ok(kind) => kind,
            Err(e) => {
                error!("Cannot apply merge operator; {e}");
                return None;
            }
        };
        trace!(?kind, "full merge");

        match kind {
            KeyKind::VQueueMeta => vqueue_meta_merge::full_merge(key, existing_val, operands),
            KeyKind::Blob => blob_table::merge::full_merge(key, existing_val, operands),
            KeyKind::Stats => crate::stats::full_merge(key, existing_val, operands),
            KeyKind::ScopeCounters => {
                crate::scope_counters_table::full_merge(existing_val, operands)
            }
            // Leftover retired keys stay: keep whatever is stored rather than
            // failing the merge, which would fail the compaction.
            KeyKind::LegacyStats => Some(existing_val.unwrap_or_default().to_vec()),
            _ => None,
        }
    }

    // Rocksdb merge operator function (partial merge)
    pub fn partial_merge(
        key: &[u8],
        _unused: Option<&[u8]>,
        operands: &MergeOperands,
    ) -> Option<Vec<u8>> {
        let mut kind_buf = key;
        let kind = match KeyKind::deserialize(&mut kind_buf) {
            Ok(kind) => kind,
            Err(e) => {
                error!("Cannot apply merge operator; {e}");
                return None;
            }
        };
        trace!(?kind, "partial merge {} operands", operands.len());

        match kind {
            KeyKind::Blob => blob_table::merge::partial_merge(key, operands),
            KeyKind::Stats => crate::stats::partial_merge(key, operands),
            KeyKind::ScopeCounters => crate::scope_counters_table::partial_merge(operands),
            _ => None,
        }
    }

    pub fn compaction_filter(_lvl: u32, key: &[u8], value: &[u8]) -> CompactionDecision {
        let mut kind_buf = key;
        let kind = match KeyKind::deserialize(&mut kind_buf) {
            Ok(kind) => kind,
            Err(e) => {
                error!("Cannot apply compaction filter; {e}");
                return CompactionDecision::Keep;
            }
        };
        trace!(?kind, "compaction filter");

        match kind {
            KeyKind::Blob => blob_table::merge::compaction_filter(key, value),
            KeyKind::Stats => crate::stats::compaction_filter(key, value),
            KeyKind::Registry => crate::registry::records::compaction_filter(key, value),
            _ => CompactionDecision::Keep,
        }
    }
}

/// Types that can be encoded to a full table key in partition store.
///
/// This trait does not guarantee logical field ordering; that depends on every
/// field's selected codec. See the module guide on field codecs and legacy codecs.
pub trait EncodeTableKey {
    const TABLE: TableKind;
    const KEY_KIND: KeyKind;

    fn serialize_to<B: BufMut>(&self, bytes: &mut B);
    fn serialized_length(&self) -> usize;
}

/// Table keys whose encoding is always exactly `N` bytes long.
pub trait FixedLengthTableKey<const N: usize>: EncodeTableKey {
    #[inline]
    fn to_bytes(&self) -> [u8; N] {
        debug_assert_eq!(self.serialized_length(), N);
        let mut buf = [0u8; N];
        self.serialize_to(&mut buf.as_mut());
        buf
    }
}

/// Types that can be decoded to an owned table key.
pub trait DecodeTableKey: Sized + std::fmt::Debug + Send + 'static {
    fn deserialize_from(bytes: &mut &[u8]) -> crate::Result<Self>;
}

/// Types that can be encoded to perform a scan prefix in partition store.
///
/// A byte-prefix scan does not require the remaining fields to be mem-comparable
/// and does not by itself establish logical ordering across those fields.
pub trait EncodeTableKeyPrefix {
    const TABLE: TableKind;
    const KEY_KIND: KeyKind;

    fn serialize_to<B: BufMut>(&self, bytes: &mut B);
    fn serialize_key_kind<B: bytes::BufMut>(bytes: &mut B);

    fn serialize(&self) -> BytesMut {
        let mut buf = BytesMut::with_capacity(self.serialized_length());
        self.serialize_to(&mut buf);
        buf
    }

    fn serialized_length(&self) -> usize;
}

/// Types that can be encoded to full keys are safe to be used for prefix scans.
impl<T> EncodeTableKeyPrefix for T
where
    T: EncodeTableKey,
{
    const TABLE: TableKind = T::TABLE;
    const KEY_KIND: KeyKind = T::KEY_KIND;

    #[inline]
    fn serialize_key_kind<B: bytes::BufMut>(bytes: &mut B) {
        Self::KEY_KIND.serialize(bytes);
    }

    #[inline]
    fn serialize_to<B: bytes::BufMut>(&self, bytes: &mut B) {
        EncodeTableKey::serialize_to(self, bytes);
    }

    #[inline]
    fn serialized_length(&self) -> usize {
        EncodeTableKey::serialized_length(self)
    }
}

/// Defines a named, table-specific key tuple and its RocksDB prefix builders.
///
/// Fields are serialized in declaration order through `KeyEncode`, which does not
/// guarantee mem-comparability. In particular, legacy string/byte fields are
/// length-prefixed, so their byte order need not match their logical order. This
/// macro preserves those layouts; it does not certify the key as ordered. The
/// separate `define_ordered_key!` macro requires ordered codecs for every field.
///
/// Given the following definition
/// ```ignore
/// define_table_key!(FooBarTable, KeyKind::Foobar, FooBarKey(foo: u32, bar: Bytes));
/// ```
///
/// This macro expands and generates two types. A concrete key type and a prefix builder
/// that can be used in iterators.
/// ```ignore
/// use bytes::{Buf, BufMut, Bytes};
/// use restate_partition_store::TableKind;
/// #[derive(Debug, Eq, PartialEq)]
/// pub struct FooBarKey {
///     pub foo: u32,
///     pub bar: Bytes,
/// }
///
/// #[derive(Default, Debug, Eq, PartialEq)]
/// pub struct FooBarKeyBuilder {
///     pub foo: Option<u32>,
///     pub bar: Option<Bytes>,
/// }
///```
///
/// A field can specify a private codec wrapper with `field: Type => Codec`.
/// Generated fields, builders, and accessors still use `Type`; encoding borrows
/// it through `Codec::from_ref`, and decoding unwraps it through `Codec::into_inner`.
macro_rules! define_table_key {
    (@field_ref $value:expr) => { $value };
    (@field_ref $value:expr, $codec:ty) => { <$codec>::from_ref($value) };
    (@decode $bytes:expr, $ty:ty) => { $crate::keys::deserialize::<$ty>($bytes) };
    (@decode $bytes:expr, $ty:ty, $codec:ty) => {
        $crate::keys::deserialize::<$codec>($bytes).map(<$codec>::into_inner)
    };

    ($table_kind:expr, $key_kind:path, $key_name:ident ( $($element: ident: $ty: ty $(=> $codec:ty)?),+ $(,)? ) ) => (paste::paste! {
        // key builder by holding references
        #[derive(Default, Debug, Eq, PartialEq, Clone)]
        pub struct [< $key_name BuilderRef >]<'a> { $(pub $element: Option<&'a $ty>),+ }

        // prefix builder impl by references
        #[allow(dead_code)]
        impl<'a> [< $key_name BuilderRef >]<'a> {
            $(pub fn $element(mut self, $element: &'a $ty) -> Self {
                self.$element = Some($element);
                self
            })+

            fn is_complete(&self) -> bool {
                $(
                if self.$element.is_none() {
                    return false;
                }
                )+
                return true;
            }

            /// Converts this prefix builder into a complete key if all the required fields are
            /// set.
            pub fn into_complete(self) -> crate::Result<[< $key_name Ref >] <'a>> {
                if !self.is_complete() {
                    return Err(restate_storage_api::StorageError::DataIntegrityError);
                }
                Ok([< $key_name Ref >] {
                    $($element: self.$element.unwrap(),)+
                })
            }
        }

        impl<'a> crate::keys::EncodeTableKeyPrefix for [<$key_name BuilderRef>]<'a> {
            const TABLE: crate::TableKind = $table_kind;
            const KEY_KIND: $crate::keys::KeyKind = $key_kind;

            #[inline]
            fn serialize_key_kind<B: bytes::BufMut>(bytes: &mut B) {
                $key_kind.serialize(bytes);
            }

            #[inline]
            fn serialize_to<B: bytes::BufMut>(&self, bytes: &mut B) {
                $key_kind.serialize(bytes);
                $(
                    if let Some(v) = &self.$element {
                        $crate::keys::serialize(
                            $crate::keys::define_table_key!(@field_ref v $(, $codec)?), bytes,
                        );
                    } else {
                        // Stop at the first None since this is a prefix scan
                        return;
                    }
                )+
            }

            #[inline]
            fn serialized_length(&self) -> usize {
                // we always need space for the key kind
                let mut serialized_length = $crate::keys::KeyKind::SERIALIZED_LENGTH;
                $(
                    if let Some(v) = &self.$element {
                        serialized_length += $crate::keys::KeyEncode::serialized_length(
                            $crate::keys::define_table_key!(@field_ref v $(, $codec)?),
                        );
                    } else {
                        // Stop at the first None since this is a prefix scan
                        return serialized_length;
                    }
                )+
                serialized_length
            }

        }

        // main key holder builder
        #[derive(Default, Debug, Eq, PartialEq, Clone)]
        pub struct [< $key_name Builder >] { $(pub $element: Option<$ty>),+ }

        // prefix builder impl
        #[allow(dead_code)]
        impl [< $key_name Builder >] {
            $(pub fn $element(mut self, $element: $ty) -> Self {
                self.$element = Some($element);
                self
            })+

            fn is_complete(&self) -> bool {
                $(
                if self.$element.is_none() {
                    return false;
                }
                )+
                return true;
            }

            /// Converts this prefix builder into a complete key if all the required fields are
            /// set.
            pub fn into_complete(self) -> crate::Result<$key_name> {
                if !self.is_complete() {
                    return Err(restate_storage_api::StorageError::DataIntegrityError);
                }
                Ok($key_name {
                    $($element: self.$element.unwrap(),)+
                })
            }
        }

        #[derive(Debug, Eq, PartialEq, Clone)]
        pub struct [< $key_name Ref >]<'a> { $(pub $element: &'a $ty),+ }

        #[allow(dead_code)]
        impl<'a> [< $key_name Ref >]<'a> {
            pub fn builder<'b>() -> [< $key_name BuilderRef >]<'b> {
                [< $key_name BuilderRef >]::default()
            }

            $(pub fn $element(&self) -> &$ty {
                &self.$element
            })+

            /// Converts this key into a prefix builder.
            pub fn into_builder(self) -> [< $key_name BuilderRef >]<'a> {
                [< $key_name BuilderRef >] {
                    $($element: Some(self.$element),)+
                }
            }
        }

        #[derive(Debug, Eq, PartialEq, Clone)]
        pub struct $key_name { $(pub $element: $ty),+ }

        #[allow(dead_code)]
        impl $key_name {
            pub fn builder() -> [< $key_name Builder >] {
                [< $key_name Builder >]::default()
            }

            $(pub fn $element(&self) -> &$ty {
                &self.$element
            })+

            /// Splits this key into its constituent parts.
            pub fn split(self) -> ($($ty,)+) {
                 ( $(self.$element,)+ )
            }

            /// Converts this key into a prefix builder.
            pub fn into_builder(self) -> [< $key_name Builder >] {
                [< $key_name Builder >] {
                    $($element: Some(self.$element),)+
                }
            }
        }


        impl crate::keys::EncodeTableKeyPrefix for [<$key_name Builder>] {
            const TABLE: crate::TableKind = $table_kind;
            const KEY_KIND: $crate::keys::KeyKind = $key_kind;

            #[inline]
            fn serialize_key_kind<B: bytes::BufMut>(bytes: &mut B) {
                $key_kind.serialize(bytes);
            }

            #[inline]
            fn serialize_to<B: bytes::BufMut>(&self, bytes: &mut B) {
                $key_kind.serialize(bytes);
                $(
                    if let Some(v) = &self.$element {
                        $crate::keys::serialize(
                            $crate::keys::define_table_key!(@field_ref v $(, $codec)?), bytes,
                        );
                    } else {
                        // Stop at the first None since this is a prefix scan
                        return;
                    }
                )+
            }

            #[inline]
            fn serialized_length(&self) -> usize {
                // we always need space for the key kind
                let mut serialized_length = $crate::keys::KeyKind::SERIALIZED_LENGTH;
                $(
                    if let Some(v) = &self.$element {
                        serialized_length += $crate::keys::KeyEncode::serialized_length(
                            $crate::keys::define_table_key!(@field_ref v $(, $codec)?),
                        );
                    } else {
                        // Stop at the first None since this is a prefix scan
                        return serialized_length;
                    }
                )+
                serialized_length
            }

        }

        // serde
        impl<'a> crate::keys::EncodeTableKey for [< $key_name Ref >]<'a> {
            const TABLE: crate::TableKind = $table_kind;
            const KEY_KIND: $crate::keys::KeyKind = $key_kind;

            #[inline]
            fn serialize_to<B: bytes::BufMut>(&self, bytes: &mut B) {
                $key_kind.serialize(bytes);
                $(
                $crate::keys::serialize(
                    $crate::keys::define_table_key!(@field_ref &self.$element $(, $codec)?), bytes,
                );
                )+
            }

            #[inline]
            fn serialized_length(&self) -> usize {
                // we always need space for the key kind
                let mut serialized_length = $crate::keys::KeyKind::SERIALIZED_LENGTH;
                $(
                    serialized_length += $crate::keys::KeyEncode::serialized_length(
                        $crate::keys::define_table_key!(@field_ref &self.$element $(, $codec)?),
                    );
                )+
                serialized_length
            }
        }

        // serde
        impl crate::keys::EncodeTableKey for $key_name {
            const TABLE: crate::TableKind = $table_kind;
            const KEY_KIND: $crate::keys::KeyKind = $key_kind;

            #[inline]
            fn serialize_to<B: bytes::BufMut>(&self, bytes: &mut B) {
                $key_kind.serialize(bytes);
                $(
                $crate::keys::serialize(
                    $crate::keys::define_table_key!(@field_ref &self.$element $(, $codec)?), bytes,
                );
                )+
            }

            #[inline]
            fn serialized_length(&self) -> usize {
                // we always need space for the key kind
                let mut serialized_length = $crate::keys::KeyKind::SERIALIZED_LENGTH;
                $(
                    serialized_length += $crate::keys::KeyEncode::serialized_length(
                        $crate::keys::define_table_key!(@field_ref &self.$element $(, $codec)?),
                    );
                )+
                serialized_length
            }
        }

        impl crate::keys::DecodeTableKey for $key_name {
            #[inline]
            fn deserialize_from(bytes: &mut &[u8]) -> crate::Result<Self> {
                {
                    let key_kind = $crate::keys::KeyKind::deserialize(bytes)?;

                    if key_kind != $key_kind {
                        return Err(restate_storage_api::StorageError::Generic(anyhow::anyhow!("supported key kind '{}' but found key kind '{}'", $key_kind, key_kind)))
                    }
                }

                $(
                    let $element = $crate::keys::define_table_key!(@decode bytes, $ty $(, $codec)?)?;
                 )+

                Ok(Self {
                    $($element,)+
                })
            }


        }
    })
}

use crate::PaddedPartitionId;
use crate::TableKind;
use crate::blob_table;
use crate::vqueue_table::vqueue_meta_merge;
pub(crate) use define_table_key;
use restate_storage_api::StorageError;
use restate_storage_api::deduplication_table::ProducerId;
use restate_storage_api::timer_table::TimerKeyKind;
use restate_types::identifiers::InvocationUuid;
use restate_types::journal_v2::{CompletionId, NotificationId, SignalIndex};

/// Encodes a table-specific field or key payload, without an ordering guarantee.
///
/// This includes both fixed-width ordered codecs and legacy non-mem-comparable
/// codecs. String/byte encodings can be length-prefixed, and some codecs consume
/// the remainder of the key. An implementation of this trait is not evidence that
/// the bytes can be used for logical range comparisons or generic ordered filters.
/// Select an [`OrderedFieldCodec`] for fields in ordered composite keys; the two
/// traits may encode the same Rust type differently.
pub trait KeyEncode {
    fn encode<B: BufMut>(&self, target: &mut B);

    fn serialized_length(&self) -> usize;
}

impl<T: KeyEncode> KeyEncode for &T {
    fn encode<B: BufMut>(&self, target: &mut B) {
        (*self).encode(target);
    }

    fn serialized_length(&self) -> usize {
        (*self).serialized_length()
    }
}

/// Decodes the table-specific representation written by [`KeyEncode`].
/// Field boundaries and ordering depend on that particular codec.
pub trait KeyDecode: Sized {
    fn decode(source: &mut &[u8]) -> crate::Result<Self>;
}

/// Codec wrapper for the legacy, non-mem-comparable scope encoding in RocksDB keys.
/// Use only for existing tables; new tables should use mem-comparable encoding.
#[derive(Debug)]
#[repr(transparent)]
pub(super) struct OptionalScope(Option<Scope>);

impl OptionalScope {
    #[inline]
    pub(super) fn from_ref(scope: &Option<Scope>) -> &Self {
        // SAFETY: OptionalScope is repr(transparent) over Option<Scope>
        // and imposes no additional validity invariants. The returned
        // shared reference preserves the input's lifetime.
        //
        // It guarantees the wrapper has the same layout and alignment
        // as its Option<Scope> field.
        unsafe { &*std::ptr::from_ref(scope).cast::<Self>() }
    }

    pub(super) fn into_inner(self) -> Option<Scope> {
        self.0
    }
}

// Prefix is `s` or `u`.
impl KeyEncode for OptionalScope {
    fn encode<B: BufMut>(&self, target: &mut B) {
        if let Some(scope) = &self.0 {
            target.put_u8(b's');
            target.put_u32(scope.len() as u32);
            target.put_slice(scope.as_bytes());
        } else {
            target.put_u8(b'u');
        }
    }

    fn serialized_length(&self) -> usize {
        match &self.0 {
            Some(scope) => 1 + size_of::<u32>() + scope.len(),
            None => 1,
        }
    }
}

impl KeyDecode for OptionalScope {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        let tag = source.get_u8();
        match tag {
            b's' => {
                let scope_len = source.get_u32() as usize;
                if scope_len == 0 {
                    return Err(StorageError::Generic(anyhow!("empty scope")));
                }
                let mut string_data = source.take(scope_len);
                // SAFETY: these bytes were serialized from a valid Scope, so they
                // are valid UTF-8 and satisfy Scope's validity requirements.
                let raw = unsafe { std::str::from_utf8_unchecked(string_data.chunk()) };
                // SAFETY: the bytes were serialized from a valid Scope, as above.
                let scope = unsafe { Scope::new_unchecked(raw) };
                string_data.advance(scope_len);
                Ok(Self(Some(scope)))
            }
            b'u' => Ok(Self(None)),
            _ => Err(StorageError::Generic(anyhow!(
                "unknown scope prefix: {tag:x?}"
            ))),
        }
    }
}

/// Codec wrapper for an optional string in a table key: `0` for `None`, or `1` followed by
/// the length-delimited string. Prefix-free and canonical, but not ordered.
#[derive(Debug)]
#[repr(transparent)]
pub(crate) struct OptionalString(Option<ReString>);

impl OptionalString {
    #[inline]
    pub(crate) fn from_ref(value: &Option<ReString>) -> &Self {
        // SAFETY: OptionalString is repr(transparent) over Option<ReString> and imposes no
        // additional validity invariants; the reference keeps the input's lifetime.
        unsafe { &*std::ptr::from_ref(value).cast::<Self>() }
    }

    pub(crate) fn into_inner(self) -> Option<ReString> {
        self.0
    }
}

impl KeyEncode for OptionalString {
    fn encode<B: BufMut>(&self, target: &mut B) {
        match &self.0 {
            Some(value) => {
                target.put_u8(1);
                value.encode(target);
            }
            None => target.put_u8(0),
        }
    }

    fn serialized_length(&self) -> usize {
        1 + self.0.as_ref().map_or(0, KeyEncode::serialized_length)
    }
}

impl KeyDecode for OptionalString {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        if !source.has_remaining() {
            return Err(StorageError::DataIntegrityError);
        }
        match source.get_u8() {
            0 => Ok(Self(None)),
            1 => Ok(Self(Some(ReString::decode(source)?))),
            tag => Err(StorageError::Generic(anyhow!(
                "unknown optional string tag: {tag:x?}"
            ))),
        }
    }
}

impl KeyEncode for Bytes {
    fn encode<B: BufMut>(&self, target: &mut B) {
        write_delimited(self, target);
    }

    fn serialized_length(&self) -> usize {
        self.len()
            + encoded_len_varint(u64::try_from(self.len()).expect("usize should fit into u64"))
    }
}

impl KeyDecode for Bytes {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        read_delimited(source)
    }
}

impl KeyEncode for ByteString {
    fn encode<B: BufMut>(&self, target: &mut B) {
        write_delimited(self, target);
    }

    fn serialized_length(&self) -> usize {
        self.len()
            + encoded_len_varint(u64::try_from(self.len()).expect("usize should fit into u64"))
    }
}

impl KeyDecode for ByteString {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        let bs = read_delimited(source)?;

        unsafe { Ok(ByteString::from_bytes_unchecked(bs)) }
    }
}

impl KeyEncode for PaddedPartitionId {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u64 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u64(**self);
    }

    fn serialized_length(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl KeyDecode for PaddedPartitionId {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(PaddedPartitionId::from(source.get_u64()))
    }
}

impl KeyEncode for u128 {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u128 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u128(*self);
    }

    fn serialized_length(&self) -> usize {
        16
    }
}

impl KeyDecode for u128 {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(source.get_u128())
    }
}

impl KeyEncode for UniqueTimestamp {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u64 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u64(self.as_u64());
    }

    fn serialized_length(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl KeyDecode for UniqueTimestamp {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        UniqueTimestamp::try_from(source.get_u64()).map_err(|e| StorageError::Conversion(e.into()))
    }
}

impl<const L: usize> KeyEncode for [u8; L] {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // stores the array as is.
        target.put_slice(self.as_ref());
    }

    fn serialized_length(&self) -> usize {
        L
    }
}

impl<const L: usize> KeyDecode for [u8; L] {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        if source.remaining() < L {
            return Err(StorageError::DataIntegrityError);
        }
        let mut buf = [0u8; L];
        source.copy_to_slice(&mut buf);
        Ok(buf)
    }
}

impl KeyEncode for u64 {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u64 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u64(*self);
    }

    fn serialized_length(&self) -> usize {
        8
    }
}

impl KeyDecode for u64 {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(source.get_u64())
    }
}

impl KeyEncode for u32 {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u32 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u32(*self);
    }

    fn serialized_length(&self) -> usize {
        4
    }
}

impl KeyDecode for u32 {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(source.get_u32())
    }
}

impl KeyEncode for u8 {
    fn encode<B: BufMut>(&self, target: &mut B) {
        // store u8 in big-endian order to support byte-wise increment operation. See `crate::scan::try_increment`.
        target.put_u8(*self);
    }

    fn serialized_length(&self) -> usize {
        1
    }
}

impl KeyDecode for u8 {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(source.get_u8())
    }
}

impl KeyEncode for &[u8] {
    fn encode<B: BufMut>(&self, target: &mut B) {
        target.put(*self);
    }

    fn serialized_length(&self) -> usize {
        self.len()
    }
}

impl KeyDecode for &[u8] {
    fn decode(_source: &mut &[u8]) -> crate::Result<Self> {
        unimplemented!("could not decode into a slice u8");
    }
}

impl KeyEncode for InvocationUuid {
    fn encode<B: BufMut>(&self, target: &mut B) {
        let slice = self.to_bytes();
        debug_assert_eq!(slice.len(), self.serialized_length());
        target.put_slice(&slice);
    }

    fn serialized_length(&self) -> usize {
        InvocationUuid::RAW_BYTES_LEN
    }
}

impl KeyDecode for InvocationUuid {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        if source.remaining() < InvocationUuid::RAW_BYTES_LEN {
            return Err(StorageError::DataIntegrityError);
        }
        let mut buf = [0u8; InvocationUuid::RAW_BYTES_LEN];

        debug_assert!(source.remaining() >= InvocationUuid::RAW_BYTES_LEN);
        source.copy_to_slice(&mut buf);
        Ok(InvocationUuid::from_bytes(buf))
    }
}

impl KeyEncode for ProducerId {
    fn encode<B: BufMut>(&self, target: &mut B) {
        match self {
            ProducerId::Partition(p) => {
                let p = PaddedPartitionId::from(*p);
                target.put_u8(0);
                KeyEncode::encode(&p, target)
            }
            ProducerId::Other(i) => {
                target.put_u8(1);
                KeyEncode::encode(i, target)
            }
            ProducerId::Producer(i) => {
                target.put_u8(2);
                KeyEncode::encode(&u128::from(*i), target)
            }
        }
    }

    fn serialized_length(&self) -> usize {
        1 + match self {
            ProducerId::Partition(p) => KeyEncode::serialized_length(&PaddedPartitionId::from(*p)),
            ProducerId::Other(i) => KeyEncode::serialized_length(i),
            ProducerId::Producer(i) => KeyEncode::serialized_length(&u128::from(*i)),
        }
    }
}

impl KeyDecode for ProducerId {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        Ok(match source.get_u8() {
            0 => {
                let padded: PaddedPartitionId = KeyDecode::decode(source)?;
                ProducerId::Partition(padded.into())
            }
            1 => ProducerId::Other(KeyDecode::decode(source)?),
            2 => ProducerId::Producer(u128::decode(source)?.into()),
            i => {
                return Err(StorageError::Generic(anyhow!(
                    "Unexpected wrong discriminator for SequenceNumberSource: {}",
                    i
                )));
            }
        })
    }
}

impl KeyEncode for TimerKeyKind {
    fn encode<B: BufMut>(&self, target: &mut B) {
        assert!(
            self.serialized_length() <= target.remaining_mut(),
            "serialization buffer has not enough space to serialize TimerKind: '{}' bytes required",
            self.serialized_length()
        );
        match self {
            TimerKeyKind::Invoke { invocation_uuid } => {
                target.put_u8(0);
                invocation_uuid.encode(target);
            }
            TimerKeyKind::CompleteJournalEntry {
                invocation_uuid,
                journal_index,
            } => {
                target.put_u8(1);
                invocation_uuid.encode(target);
                journal_index.encode(target);
            }
            TimerKeyKind::CleanInvocationStatus { invocation_uuid } => {
                target.put_u8(2);
                invocation_uuid.encode(target);
            }
            TimerKeyKind::NeoInvoke { invocation_uuid } => {
                target.put_u8(3);
                invocation_uuid.encode(target);
            }
        }
    }

    fn serialized_length(&self) -> usize {
        1 + match self {
            TimerKeyKind::Invoke { invocation_uuid } => {
                KeyEncode::serialized_length(invocation_uuid)
            }
            TimerKeyKind::NeoInvoke { invocation_uuid } => {
                KeyEncode::serialized_length(invocation_uuid)
            }
            TimerKeyKind::CompleteJournalEntry {
                invocation_uuid,
                journal_index,
            } => {
                KeyEncode::serialized_length(invocation_uuid)
                    + KeyEncode::serialized_length(journal_index)
            }
            TimerKeyKind::CleanInvocationStatus { invocation_uuid } => {
                KeyEncode::serialized_length(invocation_uuid)
            }
        }
    }
}

impl KeyDecode for TimerKeyKind {
    fn decode(source: &mut &[u8]) -> crate::partition_store::Result<Self> {
        if source.remaining() < mem::size_of::<u8>() {
            return Err(StorageError::Generic(anyhow!(
                "TimerKind discriminator byte is missing"
            )));
        }

        Ok(match source.get_u8() {
            0 => {
                let invocation_uuid = InvocationUuid::decode(source)?;
                TimerKeyKind::Invoke { invocation_uuid }
            }
            1 => {
                let invocation_uuid = InvocationUuid::decode(source)?;
                let journal_index = u32::decode(source)?;
                TimerKeyKind::CompleteJournalEntry {
                    invocation_uuid,
                    journal_index,
                }
            }
            2 => {
                let invocation_uuid = InvocationUuid::decode(source)?;
                TimerKeyKind::CleanInvocationStatus { invocation_uuid }
            }
            3 => {
                let invocation_uuid = InvocationUuid::decode(source)?;
                TimerKeyKind::NeoInvoke { invocation_uuid }
            }
            i => {
                return Err(StorageError::Generic(anyhow!(
                    "Unknown discriminator for TimerKind: '{}'",
                    i
                )));
            }
        })
    }
}

/// The `SignalName` variant writes raw trailing bytes and must be the final field.
/// Names sort lexicographically there, but are not prefix-free/composable ordered fields.
impl KeyEncode for NotificationId {
    fn encode<B: BufMut>(&self, target: &mut B) {
        assert!(
            self.serialized_length() <= target.remaining_mut(),
            "serialization buffer has not enough space to serialize NotificationId: '{}' bytes required",
            self.serialized_length()
        );
        match self {
            NotificationId::CompletionId(ci) => {
                target.put_u8(0);
                target.put_u32(*ci);
            }
            NotificationId::SignalIndex(si) => {
                target.put_u8(1);
                target.put_u32(*si);
            }
            NotificationId::SignalName(name) => {
                target.put_u8(2);
                target.put(name.clone().into_bytes());
            }
        }
    }

    fn serialized_length(&self) -> usize {
        1 + match self {
            NotificationId::CompletionId(_) => size_of::<CompletionId>(),
            NotificationId::SignalIndex(_) => size_of::<SignalIndex>(),
            NotificationId::SignalName(n) => n.len(),
        }
    }
}

impl KeyDecode for NotificationId {
    fn decode(source: &mut &[u8]) -> crate::partition_store::Result<Self> {
        if source.remaining() < mem::size_of::<u8>() {
            return Err(StorageError::Generic(anyhow!(
                "NotificationId discriminator byte is missing"
            )));
        }

        Ok(match source.get_u8() {
            0 => {
                let completion_index = u32::decode(source)?;
                NotificationId::CompletionId(completion_index)
            }
            1 => {
                let signal_index = u32::decode(source)?;
                NotificationId::SignalIndex(signal_index)
            }
            2 => {
                let signal_name = ByteString::try_from(source.copy_to_bytes(source.remaining()))
                    .map_err(|err| StorageError::Generic(err.into()))?;
                NotificationId::SignalName(signal_name)
            }
            i => {
                return Err(StorageError::Generic(anyhow!(
                    "Unknown discriminator for NotificationId: '{}'",
                    i
                )));
            }
        })
    }
}

impl KeyEncode for BlobId {
    fn encode<B: BufMut>(&self, target: &mut B) {
        target.put_slice(self.as_bytes());
    }

    fn serialized_length(&self) -> usize {
        BlobId::RAW_BYTES_LEN
    }
}

impl KeyDecode for BlobId {
    fn decode(source: &mut &[u8]) -> crate::Result<Self> {
        let (bytes, rest) = source
            .split_first_chunk::<{ BlobId::RAW_BYTES_LEN }>()
            .ok_or(StorageError::DataIntegrityError)?;
        *source = rest;
        BlobId::try_from(&bytes[..]).map_err(|_| StorageError::DataIntegrityError)
    }
}

// Preserve the legacy, non-mem-comparable string format. The same value types
// have separate ordered codecs in fields.rs.
macro_rules! impl_string_key_codec {
    ($t:ty) => {
        impl KeyEncode for $t {
            fn encode<B: BufMut>(&self, target: &mut B) {
                write_delimited(self.as_bytes(), target);
            }

            fn serialized_length(&self) -> usize {
                encoded_len_varint(u64::try_from(self.len()).expect("usize fitting into u64"))
                    + self.len()
            }
        }

        impl KeyDecode for $t {
            fn decode(source: &mut &[u8]) -> crate::Result<Self> {
                let len = prost::encoding::decode_varint(source)
                    .map_err(|error| StorageError::Generic(error.into()))
                    .and_then(|len| {
                        usize::try_from(len).map_err(|err| StorageError::Generic(err.into()))
                    })?;

                // SAFETY: previously serialized as valid UTF-8
                let result = <$t>::from(unsafe { str::from_utf8_unchecked(&source[..len]) });
                source.advance(len);
                Ok(result)
            }
        }
    };
}

impl_string_key_codec!(ReString);
impl_string_key_codec!(ServiceName);

#[inline]
fn write_delimited<B: BufMut>(source: impl AsRef<[u8]>, target: &mut B) {
    let source = source.as_ref();
    prost::encoding::encode_varint(source.len() as u64, target);
    target.put(source);
}

#[inline]
fn read_delimited(source: &mut &[u8]) -> crate::Result<Bytes> {
    let len = prost::encoding::decode_varint(source)
        .map_err(|error| StorageError::Generic(error.into()))?;
    Ok(source.copy_to_bytes(len as usize))
}

#[inline]
pub(crate) fn serialize<T: KeyEncode, B: BufMut>(what: &T, target: &mut B) {
    what.encode(target);
}

#[inline]
pub(crate) fn deserialize<T: KeyDecode>(source: &mut &[u8]) -> crate::Result<T> {
    T::decode(source)
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use strum::IntoEnumIterator;

    use restate_types::LockName;

    use crate::locks_table::{LockKey, LockKeyRef};

    use super::*;

    #[test]
    fn scope_codec_preserves_legacy_keys_and_prefixes() {
        fn assert_encoded(key: &impl EncodeTableKeyPrefix, expected: &[u8]) {
            assert_eq!(key.serialized_length(), expected.len());
            assert_eq!(key.serialize().as_ref(), expected);
        }

        let partition_key = 42u64;
        let lock_name = LockName::parse("svc/key").unwrap();
        for (scope, scope_bytes) in [
            (None, b"u".as_slice()),
            (
                Some(Scope::try_from_static("tenant").unwrap()),
                b"s\0\0\0\x06tenant".as_slice(),
            ),
        ] {
            let mut expected = b"lo\0\0\0\0\0\0\0\x2a".to_vec();
            let owned = LockKey::builder().partition_key(partition_key);
            let borrowed = LockKeyRef::builder().partition_key(&partition_key);
            assert_encoded(&owned, &expected);
            assert_encoded(&borrowed, &expected);

            // An explicitly unscoped prefix must include `u`; an unspecified
            // scope above must stop before it.
            expected.extend_from_slice(scope_bytes);
            let owned = owned.optional_scope(scope.clone());
            let borrowed = borrowed.optional_scope(&scope);
            assert_encoded(&owned, &expected);
            assert_encoded(&borrowed, &expected);

            expected.extend_from_slice(b"svc/key");
            let owned = owned.lock_name(lock_name.clone());
            let borrowed = borrowed.lock_name(&lock_name);
            assert_encoded(&owned, &expected);
            assert_encoded(&borrowed, &expected);

            let owned = owned.into_complete().unwrap();
            let borrowed = borrowed.into_complete().unwrap();
            assert_encoded(&owned, &expected);
            assert_encoded(&borrowed, &expected);
            let _: &Option<Scope> = owned.optional_scope();
            let _: &Option<Scope> = borrowed.optional_scope();

            let mut bytes = expected.as_slice();
            let decoded = LockKey::deserialize_from(&mut bytes).unwrap();
            assert_eq!(decoded, owned);
            let (decoded_partition, decoded_scope, decoded_name) = decoded.split();
            assert_eq!(decoded_partition, partition_key);
            assert_eq!(decoded_scope, scope);
            assert_eq!(decoded_name, lock_name);
        }
    }

    #[test]
    fn write_read_round_trip() {
        let mut buf = BytesMut::new();
        write_delimited("hello", &mut buf);
        write_delimited(" ", &mut buf);
        write_delimited("world", &mut buf);

        let mut got = buf.as_ref();
        assert_eq!(read_delimited(&mut got).unwrap(), "hello");
        assert_eq!(read_delimited(&mut got).unwrap(), " ");
        assert_eq!(read_delimited(&mut got).unwrap(), "world");
    }

    fn concat(a: &'static str, b: &'static str) -> Bytes {
        let mut buf = BytesMut::new();
        write_delimited(a, &mut buf);
        write_delimited(b, &mut buf);
        buf.freeze()
    }

    #[test]
    fn write_delim_keeps_lexicographical_sorting() {
        assert!(concat("a", "b") < concat("a", "c"));
        assert!(concat("a", "") < concat("d", ""));
    }

    #[test]
    fn invocation_uuid_roundtrip() {
        let uuid = InvocationUuid::mock_random();

        let mut buf = BytesMut::new();
        uuid.encode(&mut buf);

        let mut got_bytes = buf.as_ref();

        assert_eq!(got_bytes.len(), uuid.serialized_length());
        let got = InvocationUuid::decode(&mut got_bytes).expect("deserialization should work");

        assert_eq!(uuid, got);
    }

    define_table_key!(
        TableKind::Deduplication,
        KeyKind::Deduplication,
        DeduplicationTestKey(value: u64)
    );

    #[test]
    fn key_prefix_mismatch() {
        let mut buffer = DeduplicationTestKey { value: 42 }.serialize();
        // overwrite the key prefix
        KeyKind::Fsm.serialize(
            &mut buffer
                .get_mut(0..KeyKind::SERIALIZED_LENGTH)
                .expect("key prefix must be present"),
        );

        let result = DeduplicationTestKey::deserialize_from(&mut buffer.as_ref());

        restate_test_util::assert!(let Err(StorageError::Generic(err)) = result);
        assert_eq!(
            err.to_string(),
            format!(
                "supported key kind '{}' but found key kind '{}'",
                KeyKind::Deduplication,
                KeyKind::Fsm
            )
        );
    }

    #[test]
    fn unknown_key_prefix() {
        let mut buffer = DeduplicationTestKey { value: 42 }.serialize();
        // overwrite the key prefix with an unknown value
        let unknown_key_prefix = b"ZZ";
        buffer
            .get_mut(0..KeyKind::SERIALIZED_LENGTH)
            .expect("key prefix should be present")
            .put_slice(unknown_key_prefix);

        let result = DeduplicationTestKey::deserialize_from(&mut buffer.as_ref());

        restate_test_util::assert!(let Err(StorageError::Generic(err)) = result);
        assert_eq!(
            err.to_string(),
            format!("unknown key kind: {unknown_key_prefix:x?}")
        );
    }

    /// Tests that the [`KeyKind`] has a bijective byte representation.
    #[test]
    fn bijective_byte_representation() {
        let key_prefix_iter = KeyKind::iter();
        let mut buffer = BytesMut::with_capacity(2);

        for key_prefix in key_prefix_iter {
            buffer.clear();

            key_prefix.serialize(&mut buffer);
            let deserialized_key_prefix =
                KeyKind::deserialize(&mut buffer).expect("valid byte representation");
            assert_eq!(key_prefix, deserialized_key_prefix);
        }
    }
}
