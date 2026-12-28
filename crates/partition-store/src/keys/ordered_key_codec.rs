// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Ordered field encodings for queue identities, enums, and timestamps.
//!
//! These are index representations, independent of the types' other storage or
//! wire formats. Enum codes follow name order and leave gaps for future variants;
//! existing codes must remain stable. `Stage::Unknown` and `EntryKind::Unknown`
//! cannot be encoded, while `Status::Unknown` is a supported value.
//!
//! Timestamp fields store their full physical representation: seconds for
//! `RoughTimestamp`, and complemented HLC bits for `Reverse<UniqueTimestamp>`.
//! Millisecond predicate literals require a separate translation in the predicate codec.
//! Taking a fixed-width field checks its length; decoding performs value checks.

use std::cmp::Reverse;

use bytes::BufMut;

use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::{Stage, Status};
use restate_types::identifiers::{CanonicalEntryId, InvocationUuid, ResourceId};
use restate_types::vqueues::{DeploymentAssignment, EntryId, EntryKind, Seq, VQueueId};

use super::fields::U64Codec;
use super::{FieldCodec, OrderedFieldCodec};

pub enum VQueueIdCodec {}

impl OrderedFieldCodec for VQueueIdCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for VQueueIdCodec {
    type Value = VQueueId;
    type Ref<'a> = &'a VQueueId;
    type Encoded<'a> = &'a [u8; VQueueId::RAW_BYTES_LEN];

    fn borrow(value: &VQueueId) -> &VQueueId {
        value
    }

    fn encode_ref<B: BufMut>(value: &VQueueId, target: &mut B) {
        target.put_slice(value.as_raw_bytes());
    }

    fn serialized_length_ref(_: &VQueueId) -> usize {
        VQueueId::RAW_BYTES_LEN
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<VQueueId> {
        Ok(VQueueId::from_raw_bytes(&mut encoded.as_ref()))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

pub enum CanonicalEntryIdCodec {}

impl OrderedFieldCodec for CanonicalEntryIdCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for CanonicalEntryIdCodec {
    type Value = CanonicalEntryId;
    type Ref<'a> = &'a CanonicalEntryId;
    type Encoded<'a> = &'a [u8; CanonicalEntryId::RAW_BYTES_LEN];

    fn borrow(value: &CanonicalEntryId) -> &CanonicalEntryId {
        value
    }

    fn encode_ref<B: BufMut>(value: &CanonicalEntryId, target: &mut B) {
        assert_ne!(
            value.kind(),
            EntryKind::Unknown,
            "unknown entry kind cannot be encoded in an index key"
        );
        target.put_slice(value.as_bytes());
    }

    fn serialized_length_ref(_: &CanonicalEntryId) -> usize {
        CanonicalEntryId::RAW_BYTES_LEN
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<CanonicalEntryId> {
        let id = CanonicalEntryId::try_from_bytes(encoded)
            .map_err(|_| StorageError::DataIntegrityError)?;
        if id.kind() == EntryKind::Unknown {
            return Err(StorageError::DataIntegrityError);
        }
        Ok(*id)
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

pub enum SeqCodec {}

impl OrderedFieldCodec for SeqCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for SeqCodec {
    type Value = Seq;
    type Ref<'a> = &'a Seq;
    type Encoded<'a> = &'a [u8; size_of::<u64>()];

    fn borrow(value: &Seq) -> &Seq {
        value
    }

    fn encode_ref<B: BufMut>(value: &Seq, target: &mut B) {
        target.put_u64(value.as_u64());
    }

    fn serialized_length_ref(_: &Seq) -> usize {
        size_of::<u64>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Seq> {
        Ok(Seq::from_bytes(*encoded))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        U64Codec::take_encoded(source)
    }
}

pub enum RoughTimestampCodec {}

impl OrderedFieldCodec for RoughTimestampCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for RoughTimestampCodec {
    type Value = RoughTimestamp;
    type Ref<'a> = &'a RoughTimestamp;
    type Encoded<'a> = &'a [u8; size_of::<u32>()];

    fn borrow(value: &RoughTimestamp) -> &RoughTimestamp {
        value
    }

    fn encode_ref<B: BufMut>(value: &RoughTimestamp, target: &mut B) {
        target.put_u32(value.as_u32());
    }

    fn serialized_length_ref(_: &RoughTimestamp) -> usize {
        size_of::<u32>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<RoughTimestamp> {
        let seconds = u32::from_be_bytes(*encoded);
        // The constructor clamps; reject the unrepresentable value on disk instead.
        if seconds > RoughTimestamp::MAX.as_u32() {
            return Err(StorageError::DataIntegrityError);
        }
        Ok(RoughTimestamp::new(seconds))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// Keeps all HLC bits while reversing their bytewise order. Logical predicate
/// bounds must be reversed too before this codec can be used for selection binding.
pub enum ReverseUniqueTimestampCodec {}

impl OrderedFieldCodec for ReverseUniqueTimestampCodec {
    const DESCENDING: bool = true;
}

impl FieldCodec for ReverseUniqueTimestampCodec {
    type Value = Reverse<UniqueTimestamp>;
    type Ref<'a> = &'a Reverse<UniqueTimestamp>;
    type Encoded<'a> = &'a [u8; size_of::<u64>()];

    fn borrow(value: &Self::Value) -> Self::Ref<'_> {
        value
    }

    fn encode_ref<B: BufMut>(value: Self::Ref<'_>, target: &mut B) {
        target.put_u64(!value.0.as_u64());
    }

    fn serialized_length_ref(_: Self::Ref<'_>) -> usize {
        size_of::<u64>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Self::Value> {
        UniqueTimestamp::try_from(!u64::from_be_bytes(*encoded))
            .map(Reverse)
            .map_err(|_| StorageError::DataIntegrityError)
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        U64Codec::take_encoded(source)
    }
}

/// A [`RoughTimestamp`] in descending order: the bitwise complement of its
/// seconds, big-endian. Used for time buckets that read newest first, such as
/// a creation time floored to its hour.
pub enum ReverseRoughTimestampCodec {}

impl OrderedFieldCodec for ReverseRoughTimestampCodec {
    const DESCENDING: bool = true;
}

impl FieldCodec for ReverseRoughTimestampCodec {
    type Value = Reverse<RoughTimestamp>;
    type Ref<'a> = &'a Reverse<RoughTimestamp>;
    type Encoded<'a> = &'a [u8; size_of::<u32>()];

    fn borrow(value: &Self::Value) -> Self::Ref<'_> {
        value
    }

    fn encode_ref<B: BufMut>(value: Self::Ref<'_>, target: &mut B) {
        target.put_u32(!value.0.as_u32());
    }

    fn serialized_length_ref(_: Self::Ref<'_>) -> usize {
        size_of::<u32>()
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Self::Value> {
        let seconds = !u32::from_be_bytes(*encoded);
        // The constructor clamps; reject the unrepresentable value on disk instead.
        if seconds > RoughTimestamp::MAX.as_u32() {
            return Err(StorageError::DataIntegrityError);
        }
        Ok(Reverse(RoughTimestamp::new(seconds)))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        RoughTimestampCodec::take_encoded(source)
    }
}

pub enum ReverseU64Codec {}

impl OrderedFieldCodec for ReverseU64Codec {
    const DESCENDING: bool = true;
}

impl FieldCodec for ReverseU64Codec {
    type Value = Reverse<u64>;
    type Ref<'a> = &'a Reverse<u64>;
    type Encoded<'a> = &'a [u8; size_of::<u64>()];

    fn borrow(value: &Self::Value) -> Self::Ref<'_> {
        value
    }

    fn encode_ref<B: BufMut>(value: Self::Ref<'_>, target: &mut B) {
        target.put_u64(!value.0);
    }

    fn serialized_length_ref(_: Self::Ref<'_>) -> usize {
        size_of::<u64>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Self::Value> {
        Ok(Reverse(!u64::from_be_bytes(*encoded)))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        U64Codec::take_encoded(source)
    }
}

// Index codes are independent of EntryKind's raw discriminants. Keep them in
// as_str() order, leaving gaps for future variants without renumbering stored keys.
pub enum EntryKindCodec {}

impl OrderedFieldCodec for EntryKindCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for EntryKindCodec {
    type Value = EntryKind;
    type Ref<'a> = &'a EntryKind;
    type Encoded<'a> = &'a [u8; 1];

    fn borrow(value: &EntryKind) -> &EntryKind {
        value
    }

    fn encode_ref<B: BufMut>(value: &EntryKind, target: &mut B) {
        target.put_u8(match value {
            EntryKind::Invocation => 10,
            EntryKind::StateMutation => 20,
            EntryKind::Unknown => panic!("unknown entry kind cannot be encoded in an index key"),
        });
    }

    fn serialized_length_ref(_: &EntryKind) -> usize {
        size_of::<u8>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<EntryKind> {
        match encoded[0] {
            10 => Ok(EntryKind::Invocation),
            20 => Ok(EntryKind::StateMutation),
            _ => Err(StorageError::DataIntegrityError),
        }
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// Stable one-byte codes in name order, with gaps for future variants. Existing codes
/// must not change.
pub enum DeploymentAssignmentCodec {}

impl OrderedFieldCodec for DeploymentAssignmentCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for DeploymentAssignmentCodec {
    type Value = DeploymentAssignment;
    type Ref<'a> = &'a DeploymentAssignment;
    type Encoded<'a> = &'a [u8; 1];

    fn borrow(value: &DeploymentAssignment) -> &DeploymentAssignment {
        value
    }

    fn encode_ref<B: BufMut>(value: &DeploymentAssignment, target: &mut B) {
        target.put_u8(match value {
            DeploymentAssignment::Affinity => 10,
            DeploymentAssignment::Pinned => 20,
        });
    }

    fn serialized_length_ref(_: &DeploymentAssignment) -> usize {
        size_of::<u8>()
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<DeploymentAssignment> {
        match encoded[0] {
            10 => Ok(DeploymentAssignment::Affinity),
            20 => Ok(DeploymentAssignment::Pinned),
            _ => Err(StorageError::DataIntegrityError),
        }
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// Stable one-byte ranks in stage-name order, independent of raw discriminants
/// and lifecycle progression. Gaps are reserved; existing ranks must not change.
pub enum StageRankCodec {}

impl OrderedFieldCodec for StageRankCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for StageRankCodec {
    type Value = Stage;
    type Ref<'a> = &'a Stage;
    type Encoded<'a> = &'a [u8; 1];

    fn borrow(value: &Stage) -> &Stage {
        value
    }

    fn encode_ref<B: BufMut>(value: &Stage, target: &mut B) {
        target.put_u8(match value {
            Stage::Finished => 10,
            Stage::Inbox => 20,
            Stage::Paused => 30,
            Stage::Running => 40,
            Stage::Suspended => 50,
            Stage::Unknown => panic!("unknown stage cannot be encoded in an index key"),
        });
    }

    fn serialized_length_ref(_: &Stage) -> usize {
        size_of::<u8>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Stage> {
        match encoded[0] {
            10 => Ok(Stage::Finished),
            20 => Ok(Stage::Inbox),
            30 => Ok(Stage::Paused),
            40 => Ok(Stage::Running),
            50 => Ok(Stage::Suspended),
            _ => Err(StorageError::DataIntegrityError),
        }
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

pub enum StatusCodec {}

impl OrderedFieldCodec for StatusCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for StatusCodec {
    type Value = Status;
    type Ref<'a> = &'a Status;
    type Encoded<'a> = &'a [u8; 1];

    fn borrow(value: &Status) -> &Status {
        value
    }

    fn encode_ref<B: BufMut>(value: &Status, target: &mut B) {
        target.put_u8(match value {
            Status::BackingOff => 10,
            Status::Cancelled => 20,
            Status::Failed => 30,
            Status::Killed => 40,
            Status::New => 50,
            Status::Scheduled => 60,
            Status::Started => 70,
            Status::Succeeded => 80,
            Status::Unknown => 90,
            Status::Yielded => 100,
        });
    }

    fn serialized_length_ref(_: &Status) -> usize {
        size_of::<u8>()
    }
    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Status> {
        match encoded[0] {
            10 => Ok(Status::BackingOff),
            20 => Ok(Status::Cancelled),
            30 => Ok(Status::Failed),
            40 => Ok(Status::Killed),
            50 => Ok(Status::New),
            60 => Ok(Status::Scheduled),
            70 => Ok(Status::Started),
            80 => Ok(Status::Succeeded),
            90 => Ok(Status::Unknown),
            100 => Ok(Status::Yielded),
            _ => Err(StorageError::DataIntegrityError),
        }
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// Raw invocation UUID bytes, matching the legacy `KeyEncode` for `InvocationUuid`
/// (journal keys). Fixed width, so byte order is the stored order.
pub enum InvocationUuidCodec {}

impl OrderedFieldCodec for InvocationUuidCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for InvocationUuidCodec {
    type Value = InvocationUuid;
    type Ref<'a> = &'a InvocationUuid;
    type Encoded<'a> = &'a [u8; InvocationUuid::RAW_BYTES_LEN];

    fn borrow(value: &InvocationUuid) -> &InvocationUuid {
        value
    }

    fn encode_ref<B: BufMut>(value: &InvocationUuid, target: &mut B) {
        target.put_slice(&value.to_bytes());
    }

    fn serialized_length_ref(_: &InvocationUuid) -> usize {
        InvocationUuid::RAW_BYTES_LEN
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<InvocationUuid> {
        Ok(InvocationUuid::from_bytes(*encoded))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// The bytes of a vqueue ID after its partition key: its length marker and digest.
/// Under a partition-key header these complete the ID (the vqueue metadata key).
/// The codec order is the raw byte order, which `VQueueId`'s `Ord` also uses.
///
/// Relies on the current fixed-size representation: the codec consumes exactly 17
/// bytes, whatever the marker holds. Canonical writers (`VQueueId::new`, `custom`,
/// and text parsing) write marker 16, but the type does not validate it, and the
/// text form omits it: a parsed literal never matches a noncanonical stored marker.
/// A variable-width ID format needs a format-aware codec and a compatibility review
/// of every key that declares this field.
pub enum VQueueIdSuffixCodec {}

/// The suffix length; fails to compile if the vqueue ID width changes.
pub const VQUEUE_ID_SUFFIX_LEN: usize =
    VQueueId::serialized_length_fixed() - size_of::<restate_types::identifiers::PartitionKey>();
static_assertions::const_assert_eq!(VQUEUE_ID_SUFFIX_LEN, 17);

impl VQueueIdSuffixCodec {
    /// The suffix of `id`, as stored after its partition key.
    pub fn suffix(id: &VQueueId) -> &[u8; VQUEUE_ID_SUFFIX_LEN] {
        id.as_raw_bytes()[size_of::<restate_types::identifiers::PartitionKey>()..]
            .try_into()
            .expect("vqueue IDs have a fixed width")
    }
}

impl OrderedFieldCodec for VQueueIdSuffixCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for VQueueIdSuffixCodec {
    type Value = [u8; VQUEUE_ID_SUFFIX_LEN];
    type Ref<'a> = &'a [u8; VQUEUE_ID_SUFFIX_LEN];
    type Encoded<'a> = &'a [u8; VQUEUE_ID_SUFFIX_LEN];

    fn borrow(value: &Self::Value) -> &Self::Value {
        value
    }

    fn encode_ref<B: BufMut>(value: &Self::Value, target: &mut B) {
        target.put_slice(value);
    }

    fn serialized_length_ref(_: &Self::Value) -> usize {
        VQUEUE_ID_SUFFIX_LEN
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<Self::Value> {
        Ok(*encoded)
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// A vqueue entry ID's raw bytes, `kind | remainder`, as stored after the partition
/// key of entry-status keys. The kind is its raw byte representation, not
/// [`EntryKindCodec`]'s rank; the two encodings are not interchangeable.
pub enum EntryIdCodec {}

const ENTRY_ID_LEN: usize = EntryId::serialized_length_fixed();

impl OrderedFieldCodec for EntryIdCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for EntryIdCodec {
    type Value = EntryId;
    type Ref<'a> = &'a EntryId;
    type Encoded<'a> = &'a [u8; ENTRY_ID_LEN];

    fn borrow(value: &EntryId) -> &EntryId {
        value
    }

    fn encode_ref<B: BufMut>(value: &EntryId, target: &mut B) {
        target.put_slice(value.as_bytes());
    }

    fn serialized_length_ref(_: &EntryId) -> usize {
        ENTRY_ID_LEN
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<EntryId> {
        let (kind, remainder) = encoded
            .split_first_chunk::<1>()
            .ok_or(StorageError::DataIntegrityError)?;
        // `Unknown` is a decoding sentinel that `EntryId::new` rejects.
        let kind = EntryKind::from_repr(kind[0])
            .filter(|kind| *kind != EntryKind::Unknown)
            .ok_or(StorageError::DataIntegrityError)?;
        let remainder = remainder
            .try_into()
            .map_err(|_| StorageError::DataIntegrityError)?;
        Ok(EntryId::new(kind, remainder))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// A descending bool in one byte: `true` is `0`, `false` is `1` (the vqueue stage
/// keys' `has_lock`, so lock holders sort first). Only those two bytes decode.
pub enum ReverseBoolCodec {}

impl OrderedFieldCodec for ReverseBoolCodec {
    const DESCENDING: bool = true;
}

impl FieldCodec for ReverseBoolCodec {
    type Value = bool;
    type Ref<'a> = bool;
    type Encoded<'a> = &'a [u8; 1];

    fn borrow(value: &bool) -> bool {
        *value
    }

    fn encode_ref<B: BufMut>(value: bool, target: &mut B) {
        target.put_u8(if value { 0 } else { 1 });
    }

    fn serialized_length_ref(_: bool) -> usize {
        1
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<bool> {
        match encoded {
            [0] => Ok(true),
            [1] => Ok(false),
            _ => Err(StorageError::DataIntegrityError),
        }
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

/// Big-endian `u64` milliseconds since the restate epoch, as the vqueue stage keys
/// store their run time. The codec value is the raw slot, which re-encodes
/// byte-identically. Canonical writers store whole seconds; the logical value is
/// the `RoughTimestamp` floored to seconds and saturated at its maximum, and
/// predicates on it translate to the raw preimage (see the timestamp translator).
pub enum RestateEpochMillisCodec {}

impl OrderedFieldCodec for RestateEpochMillisCodec {
    const DESCENDING: bool = false;
}

impl FieldCodec for RestateEpochMillisCodec {
    type Value = u64;
    type Ref<'a> = u64;
    type Encoded<'a> = &'a [u8; size_of::<u64>()];

    fn borrow(value: &u64) -> u64 {
        *value
    }

    fn encode_ref<B: BufMut>(value: u64, target: &mut B) {
        target.put_u64(value);
    }

    fn serialized_length_ref(_: u64) -> usize {
        size_of::<u64>()
    }

    fn decode_encoded(encoded: Self::Encoded<'_>) -> crate::Result<u64> {
        Ok(u64::from_be_bytes(*encoded))
    }

    fn take_encoded<'a>(source: &mut &'a [u8]) -> crate::Result<Self::Encoded<'a>> {
        let Some((encoded, remaining)) = source.split_first_chunk() else {
            return Err(StorageError::DataIntegrityError);
        };
        *source = remaining;
        Ok(encoded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reverse_bools_sort_true_first_and_decode_strictly() {
        let encode = |value: bool| {
            let mut bytes = Vec::new();
            ReverseBoolCodec::encode_field(&value, &mut bytes);
            bytes
        };
        assert!(encode(true) < encode(false));
        for value in [true, false] {
            assert_eq!(
                ReverseBoolCodec::decode_field(&mut encode(value).as_slice()).unwrap(),
                value
            );
        }
        assert!(matches!(
            ReverseBoolCodec::decode_field(&mut [2u8].as_slice()),
            Err(StorageError::DataIntegrityError)
        ));
    }

    #[test]
    fn entry_ids_keep_raw_kinds_and_reject_unknown_ones() {
        for kind in [EntryKind::Invocation, EntryKind::StateMutation] {
            let id = EntryId::new(kind, [7; EntryId::REMAINDER_LEN]);
            let mut bytes = Vec::new();
            EntryIdCodec::encode_field(&id, &mut bytes);
            assert_eq!(bytes, id.as_bytes());
            assert_eq!(
                EntryIdCodec::decode_field(&mut bytes.as_slice()).unwrap(),
                id
            );
        }
        // The reserved `Unknown` byte and an unassigned byte are storage errors.
        for kind in [0x00, 0xff] {
            let mut bytes = [0; ENTRY_ID_LEN];
            bytes[0] = kind;
            assert!(matches!(
                EntryIdCodec::decode_field(&mut bytes.as_slice()),
                Err(StorageError::DataIntegrityError)
            ));
        }
    }

    #[test]
    fn vqueue_ids_preserve_order_and_round_trip() {
        let mut previous = None;
        for id in [
            VQueueId::new(0, &[0; 16]),
            VQueueId::new(255, &[255; 16]),
            VQueueId::new(256, &[0; 16]),
            VQueueId::new(256, &[255; 16]),
            VQueueId::new(u64::MAX, &[255; 16]),
        ] {
            let mut bytes = Vec::new();
            VQueueIdCodec::encode_field(&id, &mut bytes);
            assert_eq!(bytes.len(), VQueueIdCodec::serialized_length(&id));
            assert_eq!(bytes.len(), VQueueId::RAW_BYTES_LEN);
            assert_eq!(bytes, id.as_raw_bytes());
            if let Some(previous) = previous {
                assert!(previous < bytes);
            }
            previous = Some(bytes.clone());

            for len in 0..bytes.len() {
                let mut truncated = &bytes[..len];
                assert!(matches!(
                    VQueueIdCodec::decode_field(&mut truncated),
                    Err(StorageError::DataIntegrityError)
                ));
                assert_eq!(truncated, &bytes[..len]);
            }

            bytes.extend_from_slice(b"suffix");
            let mut remaining = bytes.as_slice();
            let encoded = VQueueIdCodec::take_encoded(&mut remaining).unwrap();
            assert_eq!(encoded.as_slice(), id.as_raw_bytes());
            assert_eq!(VQueueIdCodec::decode_encoded(encoded).unwrap(), id);
            assert_eq!(remaining, b"suffix");

            let mut remaining = bytes.as_slice();
            assert_eq!(VQueueIdCodec::decode_field(&mut remaining).unwrap(), id);
            assert_eq!(remaining, b"suffix");
        }
    }

    #[test]
    fn rough_timestamps_preserve_order_and_reject_invalid_encoding() {
        let mut previous = None;
        for timestamp in [
            RoughTimestamp::RESTATE_EPOCH,
            RoughTimestamp::new(255),
            RoughTimestamp::new(256),
            RoughTimestamp::MAX,
        ] {
            let mut bytes = Vec::new();
            RoughTimestampCodec::encode_field(&timestamp, &mut bytes);
            assert_eq!(bytes.len(), size_of::<u32>());
            assert_eq!(bytes, timestamp.as_u32().to_be_bytes());
            if let Some(previous) = previous {
                assert!(previous < bytes);
            }
            previous = Some(bytes.clone());
            bytes.push(42);
            let mut remaining = bytes.as_slice();
            assert_eq!(
                RoughTimestampCodec::decode_field(&mut remaining).unwrap(),
                timestamp
            );
            assert_eq!(remaining, [42]);
        }
        assert!(RoughTimestampCodec::decode_encoded(&u32::MAX.to_be_bytes()).is_err());
        for len in 0..size_of::<u32>() {
            assert!(RoughTimestampCodec::decode_field(&mut &[0; 4][..len]).is_err());
        }
    }

    #[test]
    fn stage_index_codec_matches_string_order_and_round_trips() {
        check_enum_index_codec::<StageRankCodec>(
            Stage::as_str,
            Some(Stage::Unknown),
            &[
                (Stage::Finished, 10),
                (Stage::Inbox, 20),
                (Stage::Paused, 30),
                (Stage::Running, 40),
                (Stage::Suspended, 50),
            ],
        );
        assert!(
            std::panic::catch_unwind(|| StageRankCodec::encode_field(
                &Stage::Unknown,
                &mut Vec::new()
            ))
            .is_err()
        );
    }

    #[test]
    fn status_index_codec_matches_string_order_and_round_trips() {
        check_enum_index_codec::<StatusCodec>(
            Status::as_str,
            None,
            &[
                (Status::BackingOff, 10),
                (Status::Cancelled, 20),
                (Status::Failed, 30),
                (Status::Killed, 40),
                (Status::New, 50),
                (Status::Scheduled, 60),
                (Status::Started, 70),
                (Status::Succeeded, 80),
                (Status::Unknown, 90),
                (Status::Yielded, 100),
            ],
        );
    }

    fn check_enum_index_codec<C>(
        name: fn(C::Value) -> &'static str,
        unencodable: Option<C::Value>,
        codes: &[(C::Value, u8)],
    ) where
        C: OrderedFieldCodec,
        C::Value: strum::VariantArray + Copy + Eq + std::fmt::Debug + std::fmt::Display,
    {
        let mut by_name: Vec<_> = <C::Value as strum::VariantArray>::VARIANTS
            .iter()
            .copied()
            .filter(|value| Some(*value) != unencodable)
            .collect();
        by_name.sort_by_key(|&value| name(value));
        assert_eq!(
            by_name,
            codes.iter().map(|&(value, _)| value).collect::<Vec<_>>()
        );
        assert!(codes.windows(2).all(|pair| pair[0].1 < pair[1].1));

        for &(value, byte) in codes {
            assert_eq!(value.to_string(), name(value));
            let mut bytes = Vec::new();
            C::encode_field(&value, &mut bytes);
            assert_eq!(bytes, [byte]);
            assert_eq!(C::serialized_length(&value), 1);

            bytes.extend_from_slice(b"suffix");
            let mut remaining = bytes.as_slice();
            let field = C::take_encoded(&mut remaining).unwrap();
            assert_eq!(field.as_ref(), &[byte]);
            assert_eq!(field.as_ref().as_ptr(), bytes.as_ptr());
            assert_eq!(C::decode_encoded(field).unwrap(), value);
            assert_eq!(remaining, b"suffix");

            let mut remaining = bytes.as_slice();
            assert_eq!(C::decode_field(&mut remaining).unwrap(), value);
            assert_eq!(remaining, b"suffix");
        }

        for byte in u8::MIN..=u8::MAX {
            if codes.iter().any(|&(_, code)| code == byte) {
                continue;
            }
            let bytes = [byte, 42];
            let mut remaining = bytes.as_slice();
            let field = C::take_encoded(&mut remaining).unwrap();
            assert_eq!(field.as_ref(), &[byte]);
            assert_eq!(remaining, &[42]);
            assert!(matches!(
                C::decode_encoded(field),
                Err(StorageError::DataIntegrityError)
            ));
        }
        assert!(C::decode_field(&mut [].as_slice()).is_err());
    }

    #[test]
    fn entry_kind_index_codec_uses_ordered_bytes_and_defers_value_validation() {
        let mut by_name: Vec<_> = <EntryKind as strum::VariantArray>::VARIANTS
            .iter()
            .copied()
            .filter(|kind| *kind != EntryKind::Unknown)
            .collect();
        by_name.sort_by_key(|kind| kind.as_str());
        assert_eq!(by_name, [EntryKind::Invocation, EntryKind::StateMutation]);

        for (kind, byte) in by_name.into_iter().zip([10, 20]) {
            assert_eq!(kind.to_string(), kind.as_str());
            assert_eq!(kind.as_str().parse::<EntryKind>().unwrap(), kind);
            let mut bytes = Vec::new();
            EntryKindCodec::encode_field(&kind, &mut bytes);
            assert_eq!(bytes, [byte]);
            assert_eq!(EntryKindCodec::serialized_length(&kind), bytes.len());

            bytes.extend_from_slice(b"suffix");
            let mut input = bytes.as_slice();
            let field = EntryKindCodec::take_encoded(&mut input).unwrap();
            assert_eq!(field, &[byte]);
            assert_eq!(field.as_ptr(), bytes.as_ptr());
            assert_eq!(EntryKindCodec::decode_encoded(field).unwrap(), kind);
            assert_eq!(input, b"suffix");

            let mut input = bytes.as_slice();
            assert_eq!(EntryKindCodec::decode_field(&mut input).unwrap(), kind);
            assert_eq!(input, b"suffix");
        }

        // Borrowing a field only checks its length. Decoding rejects every
        // unassigned code, including the raw enum discriminants and Unknown.
        for byte in u8::MIN..=u8::MAX {
            if [10, 20].contains(&byte) {
                continue;
            }
            let bytes = [byte, 42];
            let mut input = bytes.as_slice();
            let field = EntryKindCodec::take_encoded(&mut input).unwrap();
            assert_eq!(field, &[byte]);
            assert_eq!(input, &[42]);
            assert!(matches!(
                EntryKindCodec::decode_encoded(field),
                Err(StorageError::DataIntegrityError)
            ));
        }
        assert!(EntryKindCodec::decode_field(&mut [].as_slice()).is_err());
        assert!(
            std::panic::catch_unwind(|| EntryKindCodec::encode_field(
                &EntryKind::Unknown,
                &mut Vec::new()
            ))
            .is_err()
        );
    }
}
