// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Blob identifiers.
//!
//! A blob stores a value outside the record that references it, such as the content of a journal
//! entry. [`BlobId`] names a blob across partitions in 27 bytes:
//!
//! ```text
//!  byte 0      1        5                13                                     27
//!       +------+--------+----------------+--------------------------------------+
//!       | kind | second | partition key  |  remainder: kind-specific, 14 bytes  |
//!       |  u8  | u32 BE |     u64 BE     |                                      |
//!       +------+--------+----------------+--------------+-------------+---------+
//!                                Journal | fingerprint  | entry index | LSN low |
//!                                        |   8 bytes    |   u32 BE    | u16 BE  |
//!                                        +--------------+-------------+---------+
//! ```
//!
//! - **kind**: a [`BlobKind`]. Each kind is its own namespace and its own contiguous key range: ids
//!   of different kinds never collide.
//! - **second**: seconds since the Restate epoch ([`RoughTimestamp`]), so blobs of one kind written
//!   around the same time are stored together.
//! - **partition key**: the key of the resource the blob belongs to.
//! - **remainder**: chosen by the kind, opaque to this module except for
//!   [journal ids](#journal-blob-ids).
//!
//! # One order for the id, its bytes and its text
//!
//! Rust's [`Ord`] for [`BlobId`], its raw bytes ([`BlobId::as_bytes`]) and its text all sort the
//! same way: by kind, second, partition key, then remainder. The struct is byte-aligned, holds its
//! fields in byte order and stores numbers big-endian. The 43-character text is `blob_1` followed
//! by three fixed-width chunks in the order-preserving base62 of [`crate::base62_util`], shown
//! here with spaces between them:
//!
//! ```text
//!  blob_1 04pCtUG 05McJmDgrvc GtrcfoJPTeALuajw0U1
//!         kind +  partition   remainder
//!         second  key
//!         7       11          19 characters
//! ```
//!
//! The order is bytewise and case-sensitive (`0` < `9` < `A` < `Z` < `a` < `z`), not
//! locale-aware.
//!
//! # Journal blob ids
//!
//! [`BlobId::for_journal_entry`] derives the id of the blob holding a journal entry's content from
//! the record that writes the entry. Every replica, and every replay of the record, derives the
//! same id without coordination:
//!
//! | Field | Value | Why |
//! |---|---|---|
//! | kind | [`BlobKind::Journal`] | Its own namespace and key range |
//! | second | the record's creation time | Locality. The record's time, not the time it is applied, is the same on every replica |
//! | partition key | the invocation's | The blob stays within the partition's key range |
//! | fingerprint | [`incarnation_fingerprint`] of the invocation incarnation | Separates invocations, and the incarnations of a reused invocation id |
//! | entry index | the entry's journal index | Separates the entries of one incarnation, in journal order |
//! | LSN low | the record's LSN modulo 65,536 | Separates the records of one second |
//!
//! The incarnation is the [`InvocationId`](crate::identifiers::InvocationId) plus its
//! `creation_seq`, the LSN of the record that created the invocation, as a [`CanonicalEntryId`].
//! The log id is deliberately not an input: after a partition split, the same record may be read
//! from another log at the same LSN, and must derive the same id.
//!
//! Times before 2022 or after 2158 are clamped to the first or last second. That only merges
//! locality buckets: the other fields still separate the ids, as the frozen-clock row below shows.
//!
//! # Why journal ids don't collide
//!
//! Journal ids are not collision-free by construction, but collisions are statistically
//! negligible. Call a *group* the ids that agree on every field stored in clear:
//!
//! ```text
//!  kind | second | partition key | fingerprint(kind | uuid | seq) | entry index | LSN low
//!  \___________ clear ____________/                                \______ clear ______/
//! ```
//!
//! - Same incarnation, same index: the same entry, which is written once, so the same id is
//!   intended. That is how replay derives it again.
//! - Same incarnation, different index: the index differs.
//! - Different incarnations: they collide only within a group, and only if their 64-bit
//!   fingerprints are equal. Modelling truncated SHA-256 as uniform, a pair collides with
//!   probability 2⁻⁶⁴ ≈ 5.4·10⁻²⁰. The expected number of collisions is at most
//!   Σ over groups C(g, 2)·2⁻⁶⁴: the birthday bound applies within a group, never across the
//!   whole store.
//!
//! Groups stay small:
//!
//! | Situation | Group size | Expected collisions |
//! |---|---|---|
//! | One record allocating for two incarnations at one index and key | None, by the rule below | 0 |
//! | Records of one log in one second, spanning fewer than 65,536 LSNs | 1: their LSNs differ in the low 16 bits | 0 |
//! | A busy log, or delayed or skewed producer timestamps | Each second split about 65,536 ways by the low LSN bits | 1,000 allocations/s on one key at one index for 100 years: 1.3·10⁻⁹; 10,000/s: 1.3·10⁻⁷ |
//! | A frozen or clamped clock | N allocations per key and index, split by the low LSN bits | N = 10⁸: 4·10⁻⁹; N = 1.55·10⁹: 10⁻⁶ |
//!
//! The estimates in the last two rows assume the allocations' low LSN bits are spread about evenly.
//! The bits are not random: they repeat every 65,536 positions of the whole log, so records an
//! exact multiple of 65,536 apart share them. Throughput alone doesn't bound a second's LSN span:
//! a record carries its producer's timestamp, which can be delayed or skewed.
//!
//! Callers cannot force a collision either. They choose the invocation uuid (through idempotency
//! keys) and the partition key (through object keys), but not the `creation_seq`, which the log
//! assigns. So fingerprints cannot be computed ahead of time, and with SHA-256 a collision takes
//! about 2³² invocations in one group. The exception is invocations migrated into vqueues: they
//! all have `creation_seq` 0, so their fingerprints are known in advance. A collision between two
//! of them still needs their outputs in the same second with LSNs an exact multiple of 65,536
//! apart, which cannot happen while the records stamped with one second span fewer than 65,536
//! LSNs, and their population is fixed at migration.
//!
//! **Rule: a blob is allocated only by the record that produces its content.** A later write of
//! content produced by an earlier record shares the existing blob or stays inline. Every record
//! that produces blob content today targets one invocation, which makes the first row impossible.
//! When another entry type becomes eligible for blobs, keep the rule and check that the records
//! producing it target one invocation.

use std::fmt;
use std::str::FromStr;

use serde_with::{DisplayFromStr, serde_as};
use sha2::{Digest, Sha256};
use zerocopy::{
    ByteEq, ByteHash, FromBytes, Immutable, IntoBytes, KnownLayout, TryFromBytes, Unaligned,
    big_endian,
};

use restate_clock::RoughTimestamp;
use restate_clock::time::MillisSinceEpoch;
use restate_sharding::{PartitionKey, WithPartitionKey};

use crate::base62_util::{decode_ordered_base62, encode_ordered_base62, ordered_base62_len};
use crate::errors::IdDecodeError;
use crate::id_util::{IdDecoder, IdEncoder, IdResourceType};
use crate::identifiers::{CanonicalEntryId, EntryIndex, ResourceId};
use crate::logs::Lsn;

/// What a blob stores. Each kind has its own [`BlobId`] namespace and remainder scheme.
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    PartialOrd,
    Ord,
    strum::Display,
    zerocopy::Immutable,
    zerocopy::KnownLayout,
    zerocopy::IntoBytes,
    zerocopy::TryFromBytes,
    zerocopy::Unaligned,
)]
#[repr(u8)]
pub enum BlobKind {
    /// A blob without a more specific kind.
    Generic = 0,
    /// The content of a journal entry. Its ids come from [`BlobId::for_journal_entry`].
    Journal = 1,
    /// A state value.
    State = 2,
}

/// Identifies a blob across partitions: `kind | second | partition key | remainder`, 27 bytes.
///
/// See the [module](self) for the layout, the order and how journal ids are derived. [`Ord`]
/// equals the order of [`Self::as_bytes`] and of the text.
///
/// Decode with [`Self::try_from_bytes`], `TryFrom<&[u8]>` or [`FromStr`]: they reject a second of
/// `u32::MAX` and unknown kinds. The zerocopy [`TryFromBytes`] methods only reject unknown kinds.
#[derive(
    ByteEq,
    ByteHash,
    Clone,
    Copy,
    PartialOrd,
    Ord,
    Immutable,
    IntoBytes,
    KnownLayout,
    TryFromBytes,
    Unaligned,
)]
#[repr(C)]
pub struct BlobId {
    kind: BlobKind,
    second: big_endian::U32,
    partition_key: big_endian::U64,
    remainder: [u8; BlobId::REMAINDER_LEN],
}

static_assertions::assert_eq_size!(BlobId, [u8; BlobId::RAW_BYTES_LEN]);
static_assertions::assert_eq_align!(BlobId, u8);

impl BlobId {
    /// Length of the kind-specific remainder.
    pub const REMAINDER_LEN: usize = 14;
    /// Length of the raw bytes, [`Self::as_bytes`].
    pub const RAW_BYTES_LEN: usize =
        size_of::<BlobKind>() + size_of::<u32>() + size_of::<PartitionKey>() + Self::REMAINDER_LEN;

    /// An id from its fields. The remainder's meaning is up to `kind`.
    pub const fn new(
        kind: BlobKind,
        second: RoughTimestamp,
        partition_key: PartitionKey,
        remainder: [u8; Self::REMAINDER_LEN],
    ) -> Self {
        Self {
            kind,
            second: big_endian::U32::new(second.as_u32()),
            partition_key: big_endian::U64::new(partition_key),
            remainder,
        }
    }

    /// The id of the blob holding the content of the journal entry at `journal_index` of the
    /// invocation `incarnation`, written by the record created at `record_time` and read at
    /// `record_lsn`.
    ///
    /// Deterministic: replaying the record derives the same id. The second is
    /// [`RoughTimestamp::from_unix_millis_clamped`] of `record_time`, the remainder a
    /// [`JournalRemainder`]. See the [module](self#journal-blob-ids) for why each input is there.
    ///
    /// Callers must allocate the blob only in the record that produces the entry's content, and
    /// write each entry once: a different content under the same incarnation and index would get
    /// the same id if its second and low LSN bits matched too.
    ///
    /// # Example
    ///
    /// ```
    /// use restate_types::blob::{BlobId, BlobKind};
    /// use restate_types::identifiers::{BaseEntryId, InvocationId, InvocationUuid, WithPartitionKey};
    /// use restate_types::logs::Lsn;
    /// use restate_types::time::MillisSinceEpoch;
    /// use restate_types::vqueues::Seq;
    ///
    /// let invocation_id = InvocationId::from_parts(42, InvocationUuid::from_u128(7));
    /// // The invocation was created by the record at LSN 1000
    /// let incarnation = BaseEntryId::from(&invocation_id).canonicalize(Seq::new(1_000));
    /// let record_time = MillisSinceEpoch::new(1_767_225_600_123);
    ///
    /// let id = BlobId::for_journal_entry(&incarnation, 3, record_time, Lsn::new(70_000));
    /// assert_eq!(id.kind(), BlobKind::Journal);
    /// assert_eq!(id.partition_key(), 42);
    /// assert_eq!(id.second().as_unix_millis(), MillisSinceEpoch::new(1_767_225_600_000));
    /// let journal = id.journal_remainder().unwrap();
    /// assert_eq!(journal.entry_index(), 3);
    /// assert_eq!(u64::from(journal.record_lsn_low_bits()), 70_000 % 65_536);
    ///
    /// // Replay derives the same id; the next entry of the same record sorts right after it
    /// assert_eq!(id, BlobId::for_journal_entry(&incarnation, 3, record_time, Lsn::new(70_000)));
    /// let next = BlobId::for_journal_entry(&incarnation, 4, record_time, Lsn::new(70_000));
    /// assert!(id < next && id.to_string() < next.to_string());
    ///
    /// // Text and bytes round trip
    /// let text = id.to_string();
    /// assert_eq!(text.len(), 43);
    /// assert_eq!(text.parse::<BlobId>(), Ok(id));
    /// assert_eq!(BlobId::try_from_bytes(id.as_bytes()), Ok(&id));
    /// ```
    pub fn for_journal_entry(
        incarnation: &CanonicalEntryId,
        journal_index: EntryIndex,
        record_time: MillisSinceEpoch,
        record_lsn: Lsn,
    ) -> Self {
        let remainder = JournalRemainder {
            fingerprint: incarnation_fingerprint(incarnation),
            entry_index: big_endian::U32::new(journal_index),
            // Truncates to the low 16 bits
            record_lsn_low: big_endian::U16::new(record_lsn.as_u64() as u16),
        };
        Self::new(
            BlobKind::Journal,
            RoughTimestamp::from_unix_millis_clamped(record_time),
            incarnation.partition_key(),
            zerocopy::transmute!(remainder),
        )
    }

    /// The second bucket, since the Restate epoch.
    ///
    /// An id decoded through the zerocopy traits, skipping [`Self::try_from_bytes`], can hold
    /// `u32::MAX`: it is returned as [`RoughTimestamp::MAX`].
    pub const fn second(&self) -> RoughTimestamp {
        RoughTimestamp::new(self.second.get())
    }

    /// The kind of blob, which is also the id's namespace.
    pub const fn kind(&self) -> BlobKind {
        self.kind
    }

    /// The kind-specific remainder.
    pub const fn remainder(&self) -> &[u8; Self::REMAINDER_LEN] {
        &self.remainder
    }

    /// The remainder of a [`BlobKind::Journal`] id, `None` for other kinds.
    pub fn journal_remainder(&self) -> Option<&JournalRemainder> {
        (self.kind == BlobKind::Journal).then(|| zerocopy::transmute_ref!(&self.remainder))
    }

    /// Borrows the raw bytes, in the layout and order of the [module](self).
    pub fn as_bytes(&self) -> &[u8; Self::RAW_BYTES_LEN] {
        zerocopy::transmute_ref!(self)
    }

    /// Borrows an id from its raw bytes, without copying. For an owned id, use
    /// `BlobId::try_from(bytes)`, which reads it directly.
    ///
    /// # Errors
    ///
    /// - [`IdDecodeError::Length`] if `bytes` is not [`Self::RAW_BYTES_LEN`] long.
    /// - [`IdDecodeError::Format`] if the kind is unknown or the second is `u32::MAX`, which is
    ///   not a [`RoughTimestamp`].
    pub fn try_from_bytes(bytes: &[u8]) -> Result<&Self, IdDecodeError> {
        if bytes.len() != Self::RAW_BYTES_LEN {
            return Err(IdDecodeError::Length);
        }
        // Rejects unknown kinds
        let id = Self::try_ref_from_bytes(bytes).map_err(|_| IdDecodeError::Format)?;
        id.check_second()?;
        Ok(id)
    }

    /// The check the zerocopy traits don't do: `u32::MAX` is not a [`RoughTimestamp`].
    fn check_second(&self) -> Result<(), IdDecodeError> {
        if self.second.get() > RoughTimestamp::MAX.as_u32() {
            return Err(IdDecodeError::Format);
        }
        Ok(())
    }
}

impl TryFrom<&[u8]> for BlobId {
    type Error = IdDecodeError;

    /// Reads an owned id from its raw bytes, validated and failing like [`BlobId::try_from_bytes`].
    ///
    /// Reading directly is cheaper than copying the borrowed id, whose odd size makes the copy
    /// stall on store forwarding.
    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        if bytes.len() != Self::RAW_BYTES_LEN {
            return Err(IdDecodeError::Length);
        }
        // Rejects unknown kinds
        let id = Self::try_read_from_bytes(bytes).map_err(|_| IdDecodeError::Format)?;
        id.check_second()?;
        Ok(id)
    }
}

/// The [`BlobId::remainder`] of a journal blob: `fingerprint | entry index | LSN low`.
///
/// Built by [`BlobId::for_journal_entry`] and read with [`BlobId::journal_remainder`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub struct JournalRemainder {
    fingerprint: [u8; 8],
    entry_index: big_endian::U32,
    record_lsn_low: big_endian::U16,
}

static_assertions::assert_eq_size!(JournalRemainder, [u8; BlobId::REMAINDER_LEN]);

impl JournalRemainder {
    /// The [`incarnation_fingerprint`] of the invocation incarnation owning the journal.
    pub fn fingerprint(&self) -> [u8; 8] {
        self.fingerprint
    }

    /// The journal index of the entry.
    pub fn entry_index(&self) -> EntryIndex {
        self.entry_index.get()
    }

    /// The low 16 bits of the LSN of the record that wrote the entry.
    pub fn record_lsn_low_bits(&self) -> u16 {
        self.record_lsn_low.get()
    }
}

/// Domain separation for [`incarnation_fingerprint`]: names the purpose and the version.
const INCARNATION_FINGERPRINT_DOMAIN: &[u8] = b"restate/journal-blob-id/v1";

// The domain and the 25 hashed bytes fit one SHA-256 block, with room for its padding.
const _: () = assert!(
    INCARNATION_FINGERPRINT_DOMAIN.len() + CanonicalEntryId::RAW_BYTES_LEN
        - size_of::<PartitionKey>()
        <= 55
);

/// The 64-bit fingerprint of an invocation incarnation in [journal blob ids](self#journal-blob-ids).
///
/// The first 8 bytes of SHA-256 over `b"restate/journal-blob-id/v1"` followed by the raw
/// `incarnation` without its partition key, `kind (1) | uuid (16) | seq (8, big-endian)`: one
/// SHA-256 block. The partition key is left out because the id stores it in clear: it cannot
/// separate ids that the clear field doesn't already separate. The result is the same on every
/// process and architecture, and is part of the stored format: do not change it.
pub fn incarnation_fingerprint(incarnation: &CanonicalEntryId) -> [u8; 8] {
    let mut hasher = Sha256::new();
    hasher.update(INCARNATION_FINGERPRINT_DOMAIN);
    hasher.update(&incarnation.as_bytes()[size_of::<PartitionKey>()..]);
    *hasher
        .finalize()
        .first_chunk()
        .expect("a SHA-256 digest has 32 bytes")
}

/// A blob referenced by a journal entry.
#[serde_as]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RelatedBlob {
    /// The blob, serialized as its text.
    #[serde_as(as = "DisplayFromStr")]
    pub id: BlobId,
    /// Size of the blob payload in bytes.
    pub size: u64,
}

impl WithPartitionKey for BlobId {
    fn partition_key(&self) -> PartitionKey {
        self.partition_key.get()
    }
}

/// The byte chunks of the text: `kind | second`, the partition key, the remainder.
const TEXT_CHUNK_LENS: [usize; 3] = [
    size_of::<BlobKind>() + size_of::<u32>(),
    size_of::<PartitionKey>(),
    BlobId::REMAINDER_LEN,
];

impl ResourceId for BlobId {
    const RAW_BYTES_LEN: usize = Self::RAW_BYTES_LEN;
    const RESOURCE_TYPE: IdResourceType = IdResourceType::Blob;

    type StrEncodedLen = generic_array::ConstArrayLength<
        {
            Self::RESOURCE_TYPE.as_str().len()
                // separator + version
                + 2
                + ordered_base62_len(TEXT_CHUNK_LENS[0])
                + ordered_base62_len(TEXT_CHUNK_LENS[1])
                + ordered_base62_len(TEXT_CHUNK_LENS[2])
        },
    >;

    fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>) {
        fn push<const N: usize>(encoder: &mut IdEncoder<BlobId>, chunk: &[u8]) {
            let width = const { ordered_base62_len(N) };
            let chunk = chunk.try_into().expect("chunk of N bytes");
            encode_ordered_base62::<N>(chunk, &mut encoder.remaining_mut()[..width]);
            encoder.advance(width);
        }
        let (kind_second, rest) = self.as_bytes().split_at(TEXT_CHUNK_LENS[0]);
        let (partition_key, remainder) = rest.split_at(TEXT_CHUNK_LENS[1]);
        push::<{ TEXT_CHUNK_LENS[0] }>(encoder, kind_second);
        push::<{ TEXT_CHUNK_LENS[1] }>(encoder, partition_key);
        push::<{ TEXT_CHUNK_LENS[2] }>(encoder, remainder);
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut encoder = IdEncoder::new();
        self.push_to_encoder(&mut encoder);
        f.write_str(encoder.as_str())
    }
}

impl fmt::Debug for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // use the same formatting for debug and display to show a consistent representation
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for BlobId {
    type Err = IdDecodeError;

    /// Parses the text written by [`Display`](fmt::Display).
    ///
    /// Fails with [`IdDecodeError::TypeMismatch`] for another resource's id, and otherwise like
    /// [`decode_ordered_base62`] and [`BlobId::try_from_bytes`].
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        fn decode<const N: usize>(
            decoder: &mut IdDecoder<'_>,
            out: &mut [u8],
        ) -> Result<(), IdDecodeError> {
            let text = decoder
                .cursor
                .next_str_exact(const { ordered_base62_len(N) })?;
            out.copy_from_slice(&decode_ordered_base62::<N>(text.as_bytes())?);
            Ok(())
        }

        let mut decoder = IdDecoder::new(input)?;
        if decoder.resource_type != Self::RESOURCE_TYPE {
            return Err(IdDecodeError::TypeMismatch);
        }
        let mut raw = [0; Self::RAW_BYTES_LEN];
        let (kind_second, rest) = raw.split_at_mut(TEXT_CHUNK_LENS[0]);
        let (partition_key, remainder) = rest.split_at_mut(TEXT_CHUNK_LENS[1]);
        decode::<{ TEXT_CHUNK_LENS[0] }>(&mut decoder, kind_second)?;
        decode::<{ TEXT_CHUNK_LENS[1] }>(&mut decoder, partition_key)?;
        decode::<{ TEXT_CHUNK_LENS[2] }>(&mut decoder, remainder)?;
        if decoder.cursor.remaining() != 0 {
            return Err(IdDecodeError::Length);
        }
        Self::try_from(&raw[..])
    }
}

#[cfg(test)]
mod tests {
    use std::mem::offset_of;

    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::identifiers::{BaseEntryId, InvocationId, InvocationUuid};
    use crate::vqueues::Seq;

    const PK: PartitionKey = 0x0102_0304_0506_0708;
    const UUID: u128 = 0x1112_1314_1516_1718_191a_1b1c_1d1e_1f20;
    /// 2026-01-01T00:00:00.123Z, 126,230,400 s after the Restate epoch.
    const RECORD_TIME: MillisSinceEpoch = MillisSinceEpoch::new(1_767_225_600_123);

    fn incarnation(partition_key: PartitionKey, uuid: u128, seq: u64) -> CanonicalEntryId {
        let invocation_id =
            InvocationId::from_parts(partition_key, InvocationUuid::from_u128(uuid));
        BaseEntryId::from(&invocation_id).canonicalize(Seq::new(seq))
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// Layout, golden vectors (computed by an independent script) and round trips.
    #[test]
    fn layout_and_golden_vectors() {
        assert_eq!(BlobId::RAW_BYTES_LEN, 27);
        assert_eq!(size_of::<BlobId>(), 27);
        assert_eq!(align_of::<BlobId>(), 1);
        assert_eq!(
            [
                offset_of!(BlobId, kind),
                offset_of!(BlobId, second),
                offset_of!(BlobId, partition_key),
                offset_of!(BlobId, remainder),
            ],
            [0, 1, 5, 13]
        );
        assert_eq!(BlobId::str_encoded_len(), 43);

        assert_eq!(
            hex(&incarnation_fingerprint(&incarnation(PK, UUID, 42))),
            "98b3b04946c36c90"
        );
        assert_eq!(
            hex(&incarnation_fingerprint(&incarnation(PK, UUID, 0))),
            "8c95ebf9626c1dbd"
        );

        let id = BlobId::for_journal_entry(
            &incarnation(PK, UUID, 42),
            3,
            RECORD_TIME,
            Lsn::new(0x0001_2345),
        );
        assert_eq!(
            hex(id.as_bytes()),
            // kind | second | partition key | fingerprint | entry index | LSN low
            "01 07861f80 0102030405060708 98b3b04946c36c90 00000003 2345".replace(' ', "")
        );
        let text = "blob_104pCtUG05McJmDgrvcGtrcfoJPTeALuajw0U1";
        assert_eq!(id.to_string(), text);
        assert_eq!(format!("{id:?}"), text);
        assert_eq!(id.second(), RoughTimestamp::new(126_230_400));
        assert_eq!(id.kind(), BlobKind::Journal);
        assert_eq!(id.partition_key(), PK);
        assert_eq!(
            &id.remainder()[..8],
            &incarnation_fingerprint(&incarnation(PK, UUID, 42))
        );
        let journal = id.journal_remainder().unwrap();
        assert_eq!(
            journal.fingerprint(),
            incarnation_fingerprint(&incarnation(PK, UUID, 42))
        );
        assert_eq!(journal.entry_index(), 3);
        assert_eq!(journal.record_lsn_low_bits(), 0x2345);

        // Round trips: bytes (borrowed, at any offset), text
        let mut buffer = [0; BlobId::RAW_BYTES_LEN + 1];
        buffer[1..].copy_from_slice(id.as_bytes());
        let borrowed = BlobId::try_from_bytes(&buffer[1..]).unwrap();
        assert_eq!(borrowed, &id);
        assert_eq!(borrowed.as_bytes().as_ptr(), buffer[1..].as_ptr());
        assert_eq!(BlobId::try_from(&buffer[1..]), Ok(id));
        assert_eq!(text.parse::<BlobId>(), Ok(id));

        // Other kinds keep their remainder opaque
        let state = BlobId::new(BlobKind::State, RoughTimestamp::MAX, u64::MAX, [0xff; 14]);
        assert_eq!(state.journal_remainder(), None);
        assert_eq!(state.second(), RoughTimestamp::MAX);
        assert_eq!(
            state.to_string(),
            "blob_10E3zjaALygHa16AHYFSKiCQOM5vAG3pNoyji3"
        );
        let zero = BlobId::new(BlobKind::Generic, RoughTimestamp::RESTATE_EPOCH, 0, [0; 14]);
        assert_eq!(zero.to_string(), format!("blob_1{}", "0".repeat(37)));
        for id in [state, zero] {
            assert_eq!(BlobId::try_from_bytes(id.as_bytes()), Ok(&id));
            assert_eq!(BlobId::try_from(&id.as_bytes()[..]), Ok(id));
            assert_eq!(id.to_string().parse::<BlobId>(), Ok(id));
        }
    }

    /// The Rust order, the byte order and the text order agree.
    #[test]
    fn order_matches_bytes_and_text() {
        let mut rng = SmallRng::seed_from_u64(0xb10b);
        let mut ids = Vec::new();
        for kind in [BlobKind::Generic, BlobKind::Journal, BlobKind::State] {
            for second in [0, 1, 61, 62, 126_230_400, u32::MAX - 1] {
                for partition_key in [0, 1, 255, 256, PK, u64::MAX - 1, u64::MAX] {
                    // Shared prefixes, a strand of one incarnation and random remainders
                    let mut remainders = vec![[0; 14], [0xff; 14]];
                    for index in [0, 1, 255, 256] {
                        let mut remainder = [0x5a; 14];
                        remainder[8..12].copy_from_slice(&u32::to_be_bytes(index));
                        remainders.push(remainder);
                    }
                    remainders.extend((0..4).map(|_| rng.random::<[u8; 14]>()));
                    // Nested loops over ascending values give the expected order
                    remainders.sort_unstable();
                    for remainder in remainders {
                        let id = BlobId::new(
                            kind,
                            RoughTimestamp::new(second),
                            partition_key,
                            remainder,
                        );
                        ids.push(id);
                    }
                }
            }
        }
        // Shuffle by sorting on a random key, then sort each way
        let mut shuffled: Vec<_> = ids.iter().map(|id| (rng.random::<u64>(), *id)).collect();
        shuffled.sort_unstable_by_key(|(key, _)| *key);
        let mut by_ord: Vec<BlobId> = shuffled.iter().map(|(_, id)| *id).collect();
        let mut by_bytes = by_ord.clone();
        let mut by_text = by_ord.clone();
        by_ord.sort();
        by_bytes.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        by_text.sort_by_cached_key(|id| id.to_string());
        assert_eq!(by_ord, ids);
        assert_eq!(by_bytes, ids);
        assert_eq!(by_text, ids);
        for id in &ids {
            assert_eq!(BlobId::try_from_bytes(id.as_bytes()), Ok(id));
            assert_eq!(id.to_string().parse::<BlobId>(), Ok(*id));
        }

        // The kind comes first: a later Journal id still sorts before an earlier State id
        let later_journal =
            BlobId::new(BlobKind::Journal, RoughTimestamp::MAX, u64::MAX, [0xff; 14]);
        let earlier_state = BlobId::new(BlobKind::State, RoughTimestamp::RESTATE_EPOCH, 0, [0; 14]);
        assert!(later_journal < earlier_state);
        assert!(later_journal.as_bytes() < earlier_state.as_bytes());
        assert!(later_journal.to_string() < earlier_state.to_string());
    }

    /// What the fingerprint and the journal id depend on. These check deterministic derivation,
    /// not collision probability.
    #[test]
    fn journal_ids_derivation() {
        let lsn = Lsn::new(1_000_000);
        let id = |incarnation: &CanonicalEntryId, index, time, lsn| {
            BlobId::for_journal_entry(incarnation, index, time, lsn)
        };
        let fingerprint = |pk, uuid, seq| incarnation_fingerprint(&incarnation(pk, uuid, seq));

        // The incarnation: a reused invocation id with another creation_seq, or distinct
        // invocations migrated into vqueues, all with creation_seq 0
        assert_ne!(fingerprint(PK, UUID, 42), fingerprint(PK, UUID, 43));
        assert_ne!(fingerprint(PK, UUID, 0), fingerprint(PK, UUID + 1, 0));
        // The partition key is stored in clear, not hashed
        assert_eq!(fingerprint(PK, UUID, 42), fingerprint(PK + 1, UUID, 42));
        let other_key = id(&incarnation(PK + 1, UUID, 42), 3, RECORD_TIME, lsn);
        let this_key = id(&incarnation(PK, UUID, 42), 3, RECORD_TIME, lsn);
        assert_ne!(other_key, this_key);
        assert_eq!(other_key.remainder(), this_key.remainder());

        // Replay, including from another log after a split: the same inputs, the same id
        let inc = incarnation(PK, UUID, 42);
        assert_eq!(id(&inc, 3, RECORD_TIME, lsn), this_key);

        // Indexes within one record: same prefix, in journal order
        let strand: Vec<_> = (0..4).map(|i| id(&inc, i, RECORD_TIME, lsn)).collect();
        assert!(strand.is_sorted() && strand.windows(2).all(|w| w[0] != w[1]));
        assert!(
            strand
                .iter()
                .all(|s| s.as_bytes()[..21] == strand[0].as_bytes()[..21])
        );

        // Records within one second differ in the low LSN bits, which repeat every 65,536
        let later_in_second = MillisSinceEpoch::new(RECORD_TIME.as_u64() + 800);
        assert_eq!(
            id(&inc, 3, later_in_second, lsn).second(),
            this_key.second()
        );
        assert_ne!(id(&inc, 3, later_in_second, Lsn::new(1_000_001)), this_key);
        assert_eq!(
            id(&inc, 3, later_in_second, Lsn::new(1_000_000 + 65_536)),
            this_key
        );
        let low = |lsn| {
            id(&inc, 3, RECORD_TIME, Lsn::new(lsn))
                .journal_remainder()
                .unwrap()
                .record_lsn_low_bits()
        };
        assert_eq!([low(65_535), low(65_536), low(65_537)], [65_535, 0, 1]);

        // Out-of-range times are clamped, merging seconds only
        let early = id(&inc, 3, MillisSinceEpoch::new(0), lsn);
        assert_eq!(early.second(), RoughTimestamp::RESTATE_EPOCH);
        assert_eq!(early.remainder(), this_key.remainder());
        assert_eq!(
            id(&inc, 3, MillisSinceEpoch::new(u64::MAX), lsn).second(),
            RoughTimestamp::MAX
        );
    }

    /// Every external decoding path rejects malformed input.
    #[test]
    fn rejects_invalid_input() {
        let id = BlobId::for_journal_entry(&incarnation(PK, UUID, 42), 3, RECORD_TIME, Lsn::new(7));
        let bytes = *id.as_bytes();

        // Bytes: length, second u32::MAX, unknown kind
        for len in [0, 26, 28] {
            let mut raw = vec![0; len];
            let n = len.min(27);
            raw[..n].copy_from_slice(&bytes[..n]);
            assert_eq!(BlobId::try_from_bytes(&raw), Err(IdDecodeError::Length));
            assert_eq!(BlobId::try_from(&raw[..]), Err(IdDecodeError::Length));
        }
        let mut max_second = bytes;
        max_second[1..5].copy_from_slice(&u32::MAX.to_be_bytes());
        let mut unknown_kind = bytes;
        unknown_kind[0] = 3;
        for raw in [max_second, unknown_kind] {
            assert_eq!(BlobId::try_from_bytes(&raw), Err(IdDecodeError::Format));
            assert_eq!(BlobId::try_from(&raw[..]), Err(IdDecodeError::Format));
        }
        // The structural zerocopy decoding checks the kind, not the second
        assert!(BlobId::try_ref_from_bytes(&unknown_kind).is_err());
        assert_eq!(
            BlobId::try_ref_from_bytes(&max_second).unwrap().second(),
            RoughTimestamp::MAX
        );

        // Text of the same invalid bytes, encoded as the chunks would be
        let text_of = |raw: &[u8; 27]| {
            let mut text = *b"blob_1-------------------------------------";
            encode_ordered_base62::<5>(raw[..5].try_into().unwrap(), &mut text[6..13]);
            encode_ordered_base62::<8>(raw[5..13].try_into().unwrap(), &mut text[13..24]);
            encode_ordered_base62::<14>(raw[13..].try_into().unwrap(), &mut text[24..]);
            String::from_utf8(text.to_vec()).unwrap()
        };
        assert_eq!(text_of(&bytes), id.to_string());
        assert_eq!(
            text_of(&max_second).parse::<BlobId>(),
            Err(IdDecodeError::Format)
        );
        assert_eq!(
            text_of(&unknown_kind).parse::<BlobId>(),
            Err(IdDecodeError::Format)
        );

        let text = id.to_string();
        for (input, error) in [
            (format!("{text}0"), IdDecodeError::Length),
            (text[..42].to_owned(), IdDecodeError::Length),
            (
                format!("{}-{}", &text[..20], &text[21..]),
                IdDecodeError::Codec,
            ),
            // A chunk value too large for its bytes
            (
                format!("{}zzzzzzzzzzz{}", &text[..13], &text[24..]),
                IdDecodeError::Format,
            ),
            (text.replacen("blob_1", "blob_2", 1), IdDecodeError::Version),
            (
                InvocationId::mock_random().to_string(),
                IdDecodeError::TypeMismatch,
            ),
        ] {
            assert_eq!(input.parse::<BlobId>(), Err(error), "{input}");
        }
    }
}
