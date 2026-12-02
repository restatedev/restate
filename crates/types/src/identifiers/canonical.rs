// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::{self, Display, Formatter};
use std::num::ParseIntError;
use std::str::FromStr;

use zerocopy::{ByteEq, ByteHash, Immutable, IntoBytes, KnownLayout, TryFromBytes, Unaligned};

use restate_sharding::PartitionKey;

use super::BaseEntryId;
use crate::errors::IdDecodeError;
use crate::id_util::{ID_RESOURCE_SEPARATOR, IdDecoder};
use crate::vqueues::{EntryId, EntryKind, ParseError, Seq};

/// Identifies one incarnation of a resource stored as a VQueue entry.
///
/// This combines [`BaseEntryId`] with a caller-assigned [`Seq`]. Equality and
/// hashing include both, so reusing a resource ID with a different sequence
/// produces a distinct canonical identity. The type does not allocate sequences
/// or check that they are unique. Its string form is the base resource ID followed
/// by `_` and the decimal sequence (for example, `inv_..._42`).
///
/// The 33-byte raw layout is the [`BaseEntryId`] followed by the sequence:
/// `partition key (8B) | kind (1B) | remainder (16B) | sequence (8B)`. Numeric
/// fields are big-endian. Ordering compares these fields in layout order, matching
/// lexicographic raw-byte order, not queue scheduling order.
///
/// The base ID is a prefix of the raw bytes, so the incarnations of one resource
/// are adjacent in that order, by sequence: an ordered key that ends with a
/// canonical ID finds every incarnation of a base ID with one prefix scan. Callers
/// create an incarnation only after the previous one has finished, with a larger
/// sequence, so the last of that range is the latest. A key that should list the
/// newest incarnation first encodes the sequence in descending order instead.
///
/// [`Self::base`] borrows the base identity without copying.
///
/// See the [identifier module](crate::identifiers) for the relationship between
/// local, base, and canonical entry IDs and their validation boundaries.
#[derive(
    Ord,
    PartialOrd,
    Clone,
    Copy,
    ByteEq,
    ByteHash,
    TryFromBytes,
    IntoBytes,
    KnownLayout,
    Immutable,
    Unaligned,
)]
#[repr(C)]
pub struct CanonicalEntryId {
    base: BaseEntryId,
    seq: Seq,
}

impl CanonicalEntryId {
    /// The size of a canonical entry ID's byte encoding.
    pub const RAW_BYTES_LEN: usize = BaseEntryId::RAW_BYTES_LEN + size_of::<Seq>();

    /// Combines a resource identity and a caller-assigned incarnation sequence.
    /// Equivalent to [`BaseEntryId::canonicalize`].
    pub const fn new(base: BaseEntryId, seq: Seq) -> Self {
        Self { base, seq }
    }

    #[inline]
    pub const fn serialized_length_fixed() -> usize {
        Self::RAW_BYTES_LEN
    }

    /// Returns the partition key component.
    pub const fn partition_key(&self) -> PartitionKey {
        self.base.partition_key()
    }

    /// Returns the sequence number component.
    pub const fn seq(&self) -> Seq {
        self.seq
    }

    /// Returns an ID for the same base resource with a different sequence.
    /// Changing the sequence changes the canonical identity.
    #[must_use]
    pub const fn with_seq(mut self, seq: Seq) -> Self {
        self.seq = seq;
        self
    }

    /// Replaces the sequence in place, changing the canonical identity.
    pub const fn set_seq(&mut self, seq: Seq) {
        self.seq = seq;
    }

    /// Returns the entry kind component.
    pub const fn kind(&self) -> EntryKind {
        self.base.kind()
    }

    /// Returns the entry ID without the partition key and sequence number.
    /// The returned view alone cannot distinguish partitions or incarnations.
    pub const fn as_entry_id(&self) -> &EntryId {
        self.base.as_entry_id()
    }

    /// Borrows the resource identity without the sequence number, without
    /// copying. Use this explicitly for operations that do not distinguish
    /// incarnations.
    pub const fn base(&self) -> &BaseEntryId {
        &self.base
    }

    /// Returns the resource identity without the sequence number.
    /// Use this explicitly for operations that do not distinguish incarnations.
    /// Copies the base ID out without allocating or validating it.
    pub const fn to_base_entry_id(self) -> BaseEntryId {
        self.base
    }

    /// Returns the raw big-endian layout without copying or validating its contents.
    pub fn as_bytes(&self) -> &[u8; Self::RAW_BYTES_LEN] {
        zerocopy::transmute_ref!(self)
    }

    /// Returns a borrowed canonical entry ID backed by `bytes`.
    ///
    /// Requires exactly [`Self::RAW_BYTES_LEN`] bytes and a valid [`EntryKind`]
    /// discriminant, including `Unknown`. All `u64` sequences are representable;
    /// this does not validate resource invariants or incarnation uniqueness.
    pub fn try_from_bytes(bytes: &[u8]) -> Result<&Self, ParseError> {
        if bytes.len() != Self::RAW_BYTES_LEN {
            return Err(ParseError::Length);
        }

        Self::try_ref_from_bytes(bytes).map_err(|_| ParseError::MalformedId)
    }

    /// Extracts the partition key from the resource ID prefix without validating
    /// the remainder or sequence number.
    pub fn extract_partition_key(encoded: &str) -> Result<PartitionKey, IdDecodeError> {
        BaseEntryId::extract_partition_key(encoded)
    }
}

impl std::fmt::Debug for CanonicalEntryId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

impl Display for CanonicalEntryId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.kind() == EntryKind::Unknown {
            return f.write_str("Unknown");
        }
        write!(f, "{}{ID_RESOURCE_SEPARATOR}{}", self.base, self.seq)
    }
}

impl AsRef<[u8]> for CanonicalEntryId {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl FromStr for CanonicalEntryId {
    type Err = CanonicalIdParseError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let mut decoder = IdDecoder::new(input)?;
        let base = BaseEntryId::decode(&mut decoder)?;
        let seq = decoder
            .cursor
            .take_remaining()?
            .strip_prefix(ID_RESOURCE_SEPARATOR)
            .ok_or(CanonicalIdParseError::MissingSequence)?;
        let seq = Seq::new(seq.parse()?);
        Ok(Self::new(base, seq))
    }
}

static_assertions::assert_eq_size!(CanonicalEntryId, [u8; CanonicalEntryId::RAW_BYTES_LEN]);
static_assertions::assert_eq_align!(CanonicalEntryId, u8);

/// Error returned when parsing a canonical identifier from its string representation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CanonicalIdParseError {
    #[error("missing sequence number suffix")]
    MissingSequence,
    #[error("invalid resource ID: {0}")]
    ResourceId(#[from] IdDecodeError),
    #[error("invalid sequence number: {0}")]
    InvalidSequence(#[from] ParseIntError),
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::identifiers::{InvocationId, InvocationUuid, StateMutationId};

    use super::*;

    // Projecting away the sequence must require an explicit accessor.
    static_assertions::assert_not_impl_any!(CanonicalEntryId: AsRef<BaseEntryId>, AsRef<EntryId>);

    #[test]
    fn canonical_identity_includes_sequence_number() {
        for base in [
            BaseEntryId::from(InvocationId::mock_random()),
            BaseEntryId::from(StateMutationId::generate(123)),
        ] {
            let id = base.canonicalize(Seq::MIN);
            let updated = id.with_seq(Seq::MAX);
            assert_ne!(id, updated);
            assert_eq!(updated.to_base_entry_id(), base);
            assert_eq!(id.seq(), Seq::MIN);
            assert_eq!(updated.seq(), Seq::MAX);
            assert_eq!(HashMap::from([(id, 1), (updated, 2)]).len(), 2);
        }
    }

    #[test]
    fn entry_id_bytes_are_big_endian_and_decode_without_copying() {
        let invocation_id = InvocationId::from_parts(
            0x0102_0304_0506_0708,
            InvocationUuid::from_bytes([0x11; InvocationUuid::RAW_BYTES_LEN]),
        );
        let entry_id =
            BaseEntryId::from(invocation_id).canonicalize(Seq::new(0x0001_0203_0405_0607));

        let mut expected = [0x11; CanonicalEntryId::RAW_BYTES_LEN];
        expected[..8].copy_from_slice(&0x0102_0304_0506_0708_u64.to_be_bytes());
        expected[8] = EntryKind::Invocation as u8;
        expected[25..].copy_from_slice(&0x0001_0203_0405_0607_u64.to_be_bytes());

        assert_eq!(AsRef::<[u8]>::as_ref(&entry_id), expected);
        let bytes = entry_id.as_bytes();
        assert_eq!(bytes, &expected);

        let decoded = CanonicalEntryId::try_from_bytes(bytes).unwrap();
        assert_eq!(decoded.as_bytes().as_ptr(), bytes.as_ptr());

        assert_eq!(decoded, &entry_id);
        // The base ID and the entry ID are borrowed from the same bytes.
        assert_eq!(decoded.base().as_bytes().as_ptr(), bytes.as_ptr());
        assert_eq!(
            decoded.as_entry_id().as_bytes().as_ptr(),
            bytes[8..].as_ptr()
        );
        assert_eq!(decoded.as_entry_id().as_bytes(), &bytes[8..25]);
        let base = decoded.to_base_entry_id();
        assert_eq!(base, BaseEntryId::from(invocation_id));
        assert_eq!(base.as_bytes(), &bytes[..25]);
        assert_eq!(base.canonicalize(decoded.seq()), *decoded);
        assert_eq!(base.to_entry_id(), EntryId::from(invocation_id));

        assert!(matches!(
            CanonicalEntryId::try_from_bytes(&bytes[..bytes.len() - 1]),
            Err(ParseError::Length)
        ));
        assert!(matches!(
            CanonicalEntryId::try_from_bytes(&[0; CanonicalEntryId::RAW_BYTES_LEN + 1]),
            Err(ParseError::Length)
        ));

        expected[8] = 0xff;
        assert!(matches!(
            CanonicalEntryId::try_from_bytes(&expected),
            Err(ParseError::MalformedId)
        ));
        expected[8] = EntryKind::Unknown as u8;
        let unknown = CanonicalEntryId::try_from_bytes(&expected).unwrap();
        assert_eq!(unknown.to_string(), "Unknown");
        assert_eq!(unknown.to_base_entry_id().to_string(), "Unknown");

        // Structural decoding and base projection preserve zero remainders,
        // including for the Unknown sentinel.
        expected[9..25].fill(0);
        for kind in [
            EntryKind::Unknown,
            EntryKind::Invocation,
            EntryKind::StateMutation,
        ] {
            expected[8] = kind as u8;
            let decoded = CanonicalEntryId::try_from_bytes(&expected).unwrap();
            let base = decoded.to_base_entry_id();
            assert_eq!(base.kind(), kind);
            assert_eq!(base.as_entry_id().remainder_bytes(), &[0; 16]);
            assert_eq!(base.canonicalize(decoded.seq()), *decoded);
        }
    }

    #[test]
    fn canonical_order_is_base_then_sequence() {
        let mut ids = Vec::new();
        // Nested iteration gives the expected logical order independently of Ord.
        for partition_key in [0, 1, 256, u64::MAX] {
            for kind in [EntryKind::Invocation, EntryKind::StateMutation] {
                for remainder in [[1; 16], [2; 16]] {
                    let base = BaseEntryId::new(partition_key, EntryId::new(kind, remainder));
                    for seq in [Seq::MIN, Seq::new(1), Seq::new(256), Seq::MAX] {
                        let id = base.canonicalize(seq);
                        assert_eq!(
                            CanonicalEntryId::try_from_bytes(id.as_bytes()).unwrap(),
                            &id
                        );
                        // A base ID's bytes prefix those of its incarnations.
                        assert!(id.as_bytes().starts_with(base.as_bytes()));
                        ids.push(id);
                    }
                }
            }
        }
        for pair in ids.windows(2) {
            assert!(pair[0] < pair[1]);
            assert!(pair[0].as_bytes() < pair[1].as_bytes());
        }
        assert_eq!(
            ids.iter()
                .copied()
                .map(|id| (id, ()))
                .collect::<HashMap<_, _>>()
                .len(),
            ids.len()
        );
    }

    #[test]
    fn canonical_id_strings_round_trip() {
        let invocation_id = InvocationId::from_parts(
            0x0102_0304_0506_0708,
            InvocationUuid::from_bytes([0x11; InvocationUuid::RAW_BYTES_LEN]),
        );
        let state_mutation_id =
            StateMutationId::from_partition_key_and_bytes(0x0807_0605_0403_0201, [0x22; 16]);
        for (base, resource_string) in [
            (BaseEntryId::from(invocation_id), invocation_id.to_string()),
            (
                BaseEntryId::from(&state_mutation_id),
                state_mutation_id.to_string(),
            ),
        ] {
            for seq in [Seq::MIN, Seq::new(42), Seq::MAX] {
                let id = base.canonicalize(seq);
                let encoded = format!("{resource_string}_{seq}");
                assert_eq!(id.to_string(), encoded);
                assert_eq!(encoded.parse::<CanonicalEntryId>().unwrap(), id);
                assert_eq!(encoded.parse::<BaseEntryId>(), Err(IdDecodeError::Length));
            }
        }
    }

    #[test]
    fn canonical_id_strings_reject_invalid_input() {
        for resource in [
            InvocationId::mock_random().to_string(),
            InvocationId::from_parts(0, InvocationUuid::from_u128(0)).to_string(),
            StateMutationId::generate(1234).to_string(),
        ] {
            for input in [resource.clone(), format!("{resource}42")] {
                assert!(matches!(
                    input.parse::<CanonicalEntryId>(),
                    Err(CanonicalIdParseError::MissingSequence)
                ));
            }
            for seq in [
                "",
                "invalid",
                "-1",
                "18446744073709551616",
                "trailing_1",
                "42_1",
            ] {
                assert!(matches!(
                    format!("{resource}_{seq}").parse::<CanonicalEntryId>(),
                    Err(CanonicalIdParseError::InvalidSequence(_))
                ));
            }
        }
        for input in ["missing-sequence", "invalid_1", "inv_1_42", "inv_2_42"] {
            assert!(matches!(
                input.parse::<CanonicalEntryId>(),
                Err(CanonicalIdParseError::ResourceId(_))
            ));
        }
    }
}
