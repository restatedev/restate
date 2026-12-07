// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Restate uses many identifiers to uniquely identify its services and entities.
//!
//! # VQueue entry identities
//!
//! VQueue entries can represent either an [`InvocationId`] or a [`StateMutationId`].
//! Three types carry progressively more context for that resource:
//!
//! | Type | Components, in raw byte order | Raw size | Identifies |
//! | --- | --- | --- | --- |
//! | [`EntryId`](crate::vqueues::EntryId) | kind + 16-byte resource remainder | 17 bytes | A resource within an externally supplied partition key |
//! | [`BaseEntryId`] | partition key + `EntryId` | 25 bytes | The resource, without distinguishing its incarnations |
//! | [`CanonicalEntryId`] | `BaseEntryId` + sequence number | 33 bytes | One incarnation of the resource |
//!
//! Use `EntryId` when the partition key is already carried by the surrounding
//! context, such as a queue ID. `BaseEntryId` provides the same identity as the
//! original resource ID, including its partition key and resource kind. Its
//! display form is the resource ID (`inv_...` or `mut_...`). `CanonicalEntryId`
//! additionally distinguishes incarnations with the same base identity; its
//! display form appends `_` and the decimal sequence number.
//!
//! The caller must supply the correct partition key and assign distinct sequences
//! when different incarnations of the same base ID must be distinguished.
//! [`BaseEntryId::canonicalize`] combines those components; it does not generate
//! a sequence or establish uniqueness. A retry or scheduling change does not by
//! itself require a new canonical identity. None of these types includes queue
//! membership, stage, lock ownership, or a run-at timestamp.
//!
//! Projecting a canonical ID to [`BaseEntryId`] deliberately discards its sequence.
//! APIs that operate on base IDs therefore cannot distinguish incarnations.
//! This projection uses [`CanonicalEntryId::to_base_entry_id`] explicitly, rather
//! than an `AsRef`, `Borrow`, or `From` conversion that could hide the loss of
//! identity. [`CanonicalEntryId::base`] borrows the base ID without copying.
//! [`CanonicalEntryId::as_entry_id`] borrows the local ID, dropping the partition key too.
//!
//! ```
//! use restate_types::identifiers::{BaseEntryId, InvocationId, InvocationUuid};
//! use restate_types::vqueues::Seq;
//!
//! let invocation = InvocationId::from_parts(7, InvocationUuid::from_u128(1));
//! let base = BaseEntryId::from(invocation);
//! let first = base.canonicalize(Seq::new(42));
//! let second = base.canonicalize(Seq::new(43));
//!
//! assert_ne!(first, second);
//! assert_eq!(first.to_base_entry_id(), second.to_base_entry_id());
//! assert_eq!(base.to_invocation_id(), Some(invocation));
//! assert_eq!(base.as_entry_id().to_base_id(7), base);
//! ```
//!
//! The raw layouts are padding-free and byte-aligned; numeric fields are
//! big-endian. Their ordering matches lexicographic raw-byte ordering. Canonical
//! IDs compare their base ID, then the sequence, so the incarnations of one
//! resource are adjacent, oldest first. This is identity order, not queue
//! scheduling order. These raw layouts
//! are distinct from the Bilrost message encoding of `EntryId`.
//!
//! Raw decoding validates the layout and enum discriminants, not resource
//! existence or resource-specific invariants.
//! [`EntryKind::Unknown`](crate::vqueues::EntryKind::Unknown)
//! is a decodable sentinel, not a usable queue entry; its `Unknown` display form
//! is diagnostic and does not round-trip through resource-ID string parsing.

mod base;
mod canonical;
mod partitioned;

pub use base::BaseEntryId;
pub use canonical::{CanonicalEntryId, CanonicalIdParseError};
pub use partitioned::PartitionedResourceId;
pub use restate_sharding::{PartitionKey, WithPartitionKey};

use std::cell::RefCell;
use std::fmt::{self, Display, Formatter};
use std::hash::Hash;
use std::mem::size_of;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use base64::Engine;
use bytes::Bytes;
use bytestring::ByteString;
use generic_array::ArrayLength;
use rand::RngExt;
use sha2::{Digest, Sha256};
use ulid::Ulid;

use self::partitioned::partitioned_resource_id;
use crate::Scope;
use crate::base62_util::{base62_encode_fixed_width_u128, base62_max_length_for_type};
use crate::errors::IdDecodeError;
use crate::id_util::IdResourceType;
use crate::id_util::{IdDecoder, IdEncoder};
use crate::invocation::{InvocationTarget, InvocationTargetType, WorkflowHandlerType};
use crate::journal_v2::SignalId;
use crate::time::MillisSinceEpoch;
use restate_encoding::{BilrostNewType, NetSerde, bilrost_as_display_from_str};

thread_local! {
    // a thread-local xxh3 hashing state to reuse its allocation since its internal buffer is quite
    // large (~500 bytes)
    static PARTITION_KEY_HASHER: RefCell<xxhash_rust::xxh3::Xxh3> = const { RefCell::new(xxhash_rust::xxh3::Xxh3::new()) };
}

/// Identifying the leader epoch of a partition processor
#[derive(
    PartialEq,
    Eq,
    Ord,
    PartialOrd,
    Clone,
    Copy,
    Hash,
    derive_more::From,
    derive_more::Into,
    derive_more::Display,
    derive_more::Debug,
    serde::Serialize,
    serde::Deserialize,
    BilrostNewType,
    NetSerde,
)]
#[display("e{}", _0)]
#[debug("e{}", _0)]
pub struct LeaderEpoch(u64);
impl LeaderEpoch {
    pub const INVALID: Self = Self(0);
    pub const INITIAL: Self = Self(1);

    pub fn next(self) -> Self {
        LeaderEpoch(self.0 + 1)
    }

    pub fn is_valid(&self) -> bool {
        self.0 > Self::INVALID.0
    }
}

impl Default for LeaderEpoch {
    fn default() -> Self {
        Self::INITIAL
    }
}

mod bilrost_encoding {
    use bilrost::encoding::{DistinguishedProxiable, Proxiable};
    use bilrost::{Canonicity, DecodeErrorKind};

    use super::LeaderEpoch;

    struct FixedLeaderEpochTag;

    impl Proxiable<FixedLeaderEpochTag> for LeaderEpoch {
        type Proxy = u64;

        fn encode_proxy(&self) -> Self::Proxy {
            self.0
        }

        fn decode_proxy(&mut self, proxy: Self::Proxy) -> Result<(), DecodeErrorKind> {
            self.0 = proxy;
            Ok(())
        }
    }

    impl DistinguishedProxiable<FixedLeaderEpochTag> for LeaderEpoch {
        fn decode_proxy_distinguished(
            &mut self,
            proxy: Self::Proxy,
        ) -> Result<Canonicity, DecodeErrorKind> {
            self.decode_proxy(proxy)?;
            Ok(Canonicity::Canonical)
        }
    }

    bilrost::delegate_proxied_encoding!(
        use encoding (bilrost::encoding::Fixed)
        to encode proxied type (LeaderEpoch) using proxy tag (FixedLeaderEpochTag)
        with encoding (bilrost::encoding::Fixed)
        including distinguished
    );
}

impl From<crate::protobuf::common::LeaderEpoch> for LeaderEpoch {
    fn from(epoch: crate::protobuf::common::LeaderEpoch) -> Self {
        Self::from(epoch.value)
    }
}

impl From<LeaderEpoch> for crate::protobuf::common::LeaderEpoch {
    fn from(epoch: LeaderEpoch) -> Self {
        let value: u64 = epoch.into();
        Self { value }
    }
}

pub use crate::sharding::PartitionId;

/// The leader epoch of a given partition
pub type PartitionLeaderEpoch = (PartitionId, LeaderEpoch);

// Just an alias
pub type EntryIndex = u32;

/// Returns the partition key computed from either the service_key, or idempotency_key, if possible
fn deterministic_partition_key(
    service_name: &str,
    service_key: Option<&str>,
    idempotency_key: Option<&str>,
) -> Option<PartitionKey> {
    service_key
        .map(partitioner::HashPartitioner::compute_partition_key)
        .or_else(|| {
            idempotency_key.map(|idempotency_key| {
                if is_controlled_idempotent_sharding_enabled() {
                    unscoped_idempotent_service_partition_key(service_name, idempotency_key)
                } else {
                    partitioner::HashPartitioner::compute_partition_key(idempotency_key)
                }
            })
        })
}

/// Number of partition keys each unscoped service can spread over.
///
/// For unscoped, non-idempotent invocations we avoid global randomness (`next_u64`) and instead
/// pick one key out of a bounded, service-specific set.
///
/// NOTE: This same constant is also used by unscoped idempotent services, where its value is
/// effectively immutable: changing it would re-shard idempotent invocations onto different
/// partitions and break deduplication. The same applies to the bucket-to-key mapping in
/// [`unscoped_service_partition_key`]. If you ever need to tune the scatter width for
/// non-idempotent services only, split this into two separate constants first.
///
/// Note: If this value ever changes, please keep it as a power of two so that the compiler can
/// optimize it to a single AND instruction instead of a real mul+shift operation.
pub const UNSCOPED_SERVICE_PARTITION_KEY_FANOUT: u64 = 512;

/// Distance between two consecutive bucket keys of a service when the buckets are evenly spaced
/// over the partition key space (`2^64 / FANOUT`).
const UNSCOPED_SERVICE_BUCKET_STRIDE: u64 = u64::MAX / UNSCOPED_SERVICE_PARTITION_KEY_FANOUT + 1;

static CONTROLLED_IDEMPOTENT_SHARDING: AtomicBool = AtomicBool::new(false);
static EVENLY_SPACED_SERVICE_BUCKETS: AtomicBool = AtomicBool::new(false);

#[inline(always)]
fn is_controlled_idempotent_sharding_enabled() -> bool {
    CONTROLLED_IDEMPOTENT_SHARDING.load(Ordering::Relaxed)
}

pub fn enable_controlled_idempotent_sharding() {
    CONTROLLED_IDEMPOTENT_SHARDING.store(true, Ordering::Relaxed)
}

#[inline(always)]
fn is_evenly_spaced_service_buckets_enabled() -> bool {
    EVENLY_SPACED_SERVICE_BUCKETS.load(Ordering::Relaxed)
}

pub fn enable_evenly_spaced_service_buckets() {
    EVENLY_SPACED_SERVICE_BUCKETS.store(true, Ordering::Relaxed)
}

/// Computes one of the deterministic partition keys assigned to an unscoped service.
///
/// Which mapping is used is fixed per cluster at provisioning time (see
/// `ClusterFeature::EvenlySpacedServiceBuckets`) and must never change afterwards, since that
/// would re-shard idempotent invocations onto different partitions:
/// - evenly spaced: `key(bucket) = H((seed, "unscoped/service/offset")) + bucket * 2^64 / FANOUT`.
///   The service's keys are spread evenly over the partition key space, so every partition of
///   an equally sized partition table owns the same number of buckets (+/- 1).
/// - hashed (legacy): `key(bucket) = H((seed, "unscoped/service", bucket))`. Each bucket key is
///   placed independently, which leaves partitions with noticeably uneven bucket counts.
///
/// The random selection happens at bucket level, not at raw key level.
#[inline]
pub fn unscoped_service_partition_key(seed: impl Hash, bucket: u64) -> PartitionKey {
    debug_assert!(bucket < UNSCOPED_SERVICE_PARTITION_KEY_FANOUT);

    if is_evenly_spaced_service_buckets_enabled() {
        evenly_spaced_service_bucket_key(seed, bucket)
    } else {
        hashed_service_bucket_key(seed, bucket)
    }
}

#[inline]
fn evenly_spaced_service_bucket_key(seed: impl Hash, bucket: u64) -> PartitionKey {
    partitioner::HashPartitioner::compute_partition_key((seed, "unscoped/service/offset"))
        .wrapping_add(bucket * UNSCOPED_SERVICE_BUCKET_STRIDE)
}

#[inline]
fn hashed_service_bucket_key(seed: impl Hash, bucket: u64) -> PartitionKey {
    partitioner::HashPartitioner::compute_partition_key((seed, "unscoped/service", bucket))
}

#[inline]
fn random_unscoped_service_partition_key(service_name: &str) -> PartitionKey {
    // Selects uniformly in [0, FAN_OUT) and maps into the service-specific key set.
    // Nothing depends on where a non-idempotent invocation lands, so the evenly spaced mapping
    // is used regardless of `ClusterFeature::EvenlySpacedServiceBuckets`.
    let bucket = rand::rng().random_range(0..UNSCOPED_SERVICE_PARTITION_KEY_FANOUT);
    evenly_spaced_service_bucket_key(service_name, bucket)
}

fn unscoped_idempotent_service_partition_key(
    service_name: &str,
    idempotency_key: &str,
) -> PartitionKey {
    let intermittent_key = partitioner::HashPartitioner::compute_partition_key(idempotency_key);
    let bucket = intermittent_key % UNSCOPED_SERVICE_PARTITION_KEY_FANOUT;

    unscoped_service_partition_key(service_name, bucket)
}

/// A family of resource identifiers that tracks the timestamp of its creation.
pub trait TimestampAwareId {
    /// The timestamp when this ID was created.
    fn timestamp(&self) -> MillisSinceEpoch;
}

// A marker trait for serializable IDs that represent restate resources or entities.
// Those could be user-facing or not.
pub trait ResourceId {
    const RAW_BYTES_LEN: usize;
    const RESOURCE_TYPE: IdResourceType;

    type StrEncodedLen: ArrayLength;

    /// The number of characters/bytes needed to string-serialize this resource identifier
    fn str_encoded_len() -> usize {
        <Self::StrEncodedLen as generic_array::typenum::Unsigned>::USIZE
    }

    /// Adds the various fields of this resource ID into the pre-initialized encoder
    fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>);
}

/// Discriminator for invocation instances
#[derive(
    Eq,
    Hash,
    PartialEq,
    Clone,
    Copy,
    Debug,
    Default,
    Ord,
    PartialOrd,
    serde_with::SerializeDisplay,
    serde_with::DeserializeFromStr,
)]
pub struct InvocationUuid(u128);

impl InvocationUuid {
    pub const RAW_BYTES_LEN: usize = size_of::<u128>();

    pub fn from_slice(b: &[u8]) -> Result<Self, IdDecodeError> {
        Ok(Self::from_u128(u128::from_be_bytes(
            b.try_into().map_err(|_| IdDecodeError::Length)?,
        )))
    }

    pub const fn from_u128(id: u128) -> Self {
        Self(id)
    }

    pub const fn from_bytes(b: [u8; Self::RAW_BYTES_LEN]) -> Self {
        Self::from_u128(u128::from_be_bytes(b))
    }

    pub const fn to_bytes(self) -> [u8; Self::RAW_BYTES_LEN] {
        self.0.to_be_bytes()
    }

    /// Returns true if [`Self::generate`] derives a deterministic id for the given inputs,
    /// meaning the same id can be reused by a later invocation (after the previous one is purged).
    pub fn is_deterministic(
        invocation_target: &InvocationTarget,
        idempotency_key: Option<&str>,
    ) -> bool {
        idempotency_key.is_some()
            || invocation_target.invocation_target_ty()
                == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)
    }

    pub fn generate(invocation_target: &InvocationTarget, idempotency_key: Option<&str>) -> Self {
        let scope = invocation_target.scope().map(Scope::as_str);
        let service_name = invocation_target.service_name();
        let key = invocation_target.key().map(|key| key.as_ref());

        // --- Rules for deterministic ID (keep in sync with `is_deterministic`)
        // * If the target is _scoped_, use the scope name as part of the hash to avoid collision
        // with unscoped requests with the same idempotency key.
        // * If the target IS a workflow run, use workflow name + key
        // * If the target IS an idempotent request, use the idempotency scope + key
        // * If the target IS NEITHER an idempotent request or a workflow run, then just generate a random ulid
        match (idempotency_key, invocation_target.invocation_target_ty()) {
            (_, InvocationTargetType::Workflow(WorkflowHandlerType::Workflow)) => {
                Self::workflow_run(
                    scope,
                    service_name,
                    key.expect("Workflow targets MUST contain a key"),
                )
            }
            (Some(idempotency_key), _) => Self::idempotent(
                scope,
                service_name,
                key,
                invocation_target.handler_name(),
                idempotency_key,
            ),
            (_, _) => InvocationUuid(Ulid::generate().into()),
        }
    }

    /// The UUID of a workflow's run: a hash of the scope, the workflow and its key.
    pub fn workflow_run(scope: Option<&str>, service_name: &str, key: &str) -> Self {
        Self::hashed(b"wf", scope, [service_name, key])
    }

    /// The UUID of an invocation with an idempotency key that isn't a workflow's run: a hash of
    /// the scope, the service, its key, the handler and the idempotency key.
    pub fn idempotent(
        scope: Option<&str>,
        service_name: &str,
        key: Option<&str>,
        handler_name: &str,
        idempotency_key: &str,
    ) -> Self {
        Self::hashed(
            b"ik",
            scope,
            std::iter::once(service_name)
                .chain(key)
                .chain([handler_name, idempotency_key]),
        )
    }

    /// The first 16 bytes of the SHA-256 of `prefix`, then of `scope` and each of `parts`, each
    /// preceded by a separator.
    fn hashed<'a>(
        prefix: &[u8],
        scope: Option<&'a str>,
        parts: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        const HASH_SEPARATOR: u8 = 0x2c;
        let mut hasher = Sha256::new();
        hasher.update(prefix);
        for part in scope.into_iter().chain(parts) {
            hasher.update([HASH_SEPARATOR]);
            hasher.update(part);
        }
        let result = hasher.finalize();
        let (int_bytes, _) = result.split_at(size_of::<u128>());
        InvocationUuid(u128::from_be_bytes(
            int_bytes
                .try_into()
                .expect("Conversion after split can't fail"),
        ))
    }
}

impl Display for InvocationUuid {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut buf = [b'0'; base62_max_length_for_type::<u128>()];
        let raw: u128 = self.0;
        let written = base62_encode_fixed_width_u128(raw, &mut buf);
        // SAFETY; the array was initialised with valid utf8 and encode_alternative_bytes only writes utf8
        f.write_str(unsafe { std::str::from_utf8_unchecked(&buf[0..written]) })
    }
}

impl FromStr for InvocationUuid {
    type Err = IdDecodeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let mut decoder = IdDecoder::new_ignore_prefix(
            crate::id_util::IdSchemeVersion::latest(),
            IdResourceType::Invocation,
            input,
        )?;

        // ulid (u128)
        let raw_ulid: u128 = decoder.cursor.decode_next()?;

        if decoder.cursor.remaining() != 0 {
            return Err(IdDecodeError::Length);
        }

        Ok(Self::from(raw_ulid))
    }
}

impl From<InvocationUuid> for Bytes {
    fn from(value: InvocationUuid) -> Self {
        Bytes::copy_from_slice(&value.to_bytes())
    }
}

impl From<u128> for InvocationUuid {
    fn from(value: u128) -> Self {
        Self(value)
    }
}

impl From<InvocationUuid> for u128 {
    fn from(value: InvocationUuid) -> Self {
        value.0
    }
}

impl From<InvocationUuid> for opentelemetry::trace::TraceId {
    fn from(value: InvocationUuid) -> Self {
        Self::from_bytes(value.to_bytes())
    }
}

impl From<InvocationUuid> for opentelemetry::trace::SpanId {
    fn from(value: InvocationUuid) -> Self {
        let raw_be_bytes = value.to_bytes();
        let last8: [u8; 8] = std::convert::TryInto::try_into(&raw_be_bytes[8..16]).unwrap();
        Self::from_bytes(last8)
    }
}

/// Id of a keyed service instance.
///
/// Services are isolated by key. This means that there cannot be two concurrent
/// invocations for the same service instance (service name, key).
#[derive(
    Eq,
    Hash,
    PartialEq,
    PartialOrd,
    Ord,
    Clone,
    Debug,
    serde::Serialize,
    serde::Deserialize,
    bilrost::Message,
)]
pub struct ServiceId {
    // TODO rename this to KeyedServiceId. This type can be used only by keyed service types (virtual objects and workflows)
    /// Identifies the grpc service
    #[bilrost(1)]
    pub service_name: ByteString,
    /// Identifies the service instance for the given service name
    #[bilrost(2)]
    pub key: ByteString,

    #[bilrost(3)]
    partition_key: PartitionKey,

    /// Optional scope for the service instance. Different scopes have separate state.
    #[bilrost(4)]
    pub scope: Option<Scope>,
}

impl ServiceId {
    pub fn new(
        scope: Option<Scope>,
        service_name: impl Into<ByteString>,
        key: impl Into<ByteString>,
    ) -> Self {
        let key = key.into();
        let partition_key = scope
            .as_ref()
            .map(|s| s.partition_key())
            .unwrap_or_else(|| partitioner::HashPartitioner::compute_partition_key(&key));
        Self {
            service_name: service_name.into(),
            key,
            partition_key,
            scope,
        }
    }

    /// # Important
    /// The `partition_key` must be hash of the `key` computed via [`HashPartitioner`],
    /// or `scope.partition_key()` if scoped.
    pub fn with_partition_key(
        partition_key: PartitionKey,
        service_name: impl Into<ByteString>,
        key: impl Into<ByteString>,
    ) -> Self {
        Self {
            service_name: service_name.into(),
            key: key.into(),
            partition_key,
            scope: None,
        }
    }

    /// # Important
    /// The `partition_key` must be hash of the `key` computed via [`HashPartitioner`],
    /// or `scope.partition_key()` if scoped.
    pub const fn from_parts(
        partition_key: PartitionKey,
        service_name: ByteString,
        key: ByteString,
    ) -> Self {
        Self {
            service_name,
            key,
            partition_key,
            scope: None,
        }
    }
}

impl WithPartitionKey for ServiceId {
    fn partition_key(&self) -> PartitionKey {
        self.partition_key
    }
}

impl Display for ServiceId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.service_name, self.key)
    }
}

/// InvocationId is a unique identifier of the invocation,
/// including enough routing information for the network service
/// to route requests to the correct partition processors.
#[derive(
    Eq,
    Hash,
    PartialEq,
    Clone,
    Copy,
    Debug,
    PartialOrd,
    Ord,
    serde_with::SerializeDisplay,
    serde_with::DeserializeFromStr,
    Default,
)]
pub struct InvocationId {
    /// Partition key of the called service
    partition_key: PartitionKey,
    /// Uniquely identifies this invocation instance
    inner: InvocationUuid,
}

restate_encoding::bilrost_as_display_from_str!(InvocationId);

pub trait WithInvocationId {
    /// Returns the invocation id
    fn invocation_id(&self) -> InvocationId;
}

pub type EncodedInvocationId = [u8; InvocationId::RAW_BYTES_LEN];

impl InvocationId {
    /// Creates a new [`InvocationId`], using a deterministic partition key from the invocation
    /// target/idempotency key when available; otherwise a random partition key is used.
    pub fn generate(invocation_target: &InvocationTarget, idempotency_key: Option<&str>) -> Self {
        Self::generate_or_else(invocation_target, idempotency_key, || {
            random_unscoped_service_partition_key(invocation_target.service_name())
        })
    }

    /// Creates a new [`InvocationId`]; prefers a deterministic partition key from the invocation
    /// target/idempotency key, otherwise uses the provided fallback function to produce one.
    pub fn generate_or_else<F>(
        invocation_target: &InvocationTarget,
        idempotency_key: Option<&str>,
        f: F,
    ) -> Self
    where
        F: FnOnce() -> PartitionKey,
    {
        let scope = invocation_target.scope();
        let partition_key = if let Some(scope) = scope {
            // Scoped invocations inherit the partition key from their owning scope
            scope.partition_key()
        } else {
            // --- Partition key generation
            // Either try to generate the deterministic partition key, if possible
            deterministic_partition_key(
                invocation_target.service_name(),
                invocation_target.key().map(|bs| bs.as_ref()),
                idempotency_key,
            )
            // If no deterministic partition key can be generated, just pick a random number
            .unwrap_or_else(f)
        };

        // --- Invocation UUID generation
        InvocationId::from_parts(
            partition_key,
            InvocationUuid::generate(invocation_target, idempotency_key),
        )
    }

    /// Every ID an invocation with idempotency key `idempotency_key` and this target can have.
    /// [`Self::generate`] derives it from them, unless the invocation is a workflow's run, whose
    /// ID derives from the workflow and its key alone. The partition key of an unscoped invocation
    /// without a key depends on the cluster's sharding of idempotent invocations
    /// ([`enable_controlled_idempotent_sharding`], [`enable_evenly_spaced_service_buckets`]): it's
    /// one of the keys any of those choices gives it.
    ///
    /// The candidates are invocation IDs, not canonical ones: an idempotent invocation keeps its
    /// ID when it runs again after being purged, with a new sequence number.
    pub fn idempotent_candidates(
        scope: Option<&Scope>,
        service_name: &str,
        key: Option<&str>,
        handler_name: &str,
        idempotency_key: &str,
    ) -> Vec<Self> {
        let partition_keys = match (scope, key) {
            (Some(scope), _) => vec![scope.partition_key()],
            (None, Some(key)) => vec![partitioner::HashPartitioner::compute_partition_key(key)],
            (None, None) => {
                let hashed = partitioner::HashPartitioner::compute_partition_key(idempotency_key);
                let bucket = hashed % UNSCOPED_SERVICE_PARTITION_KEY_FANOUT;
                vec![
                    hashed,
                    hashed_service_bucket_key(service_name, bucket),
                    evenly_spaced_service_bucket_key(service_name, bucket),
                ]
            }
        };
        let scope = scope.map(Scope::as_str);
        let uuids: Vec<_> = std::iter::once(InvocationUuid::idempotent(
            scope,
            service_name,
            key,
            handler_name,
            idempotency_key,
        ))
        .chain(key.map(|key| InvocationUuid::workflow_run(scope, service_name, key)))
        .collect();
        partition_keys
            .into_iter()
            .flat_map(|partition_key| {
                uuids
                    .iter()
                    .map(move |uuid| Self::from_parts(partition_key, *uuid))
            })
            .collect()
    }

    #[inline]
    pub const fn from_parts(partition_key: PartitionKey, invocation_uuid: InvocationUuid) -> Self {
        Self {
            partition_key,
            inner: invocation_uuid,
        }
    }

    pub fn from_slice(b: &[u8]) -> Result<Self, IdDecodeError> {
        Self::try_from(b)
    }

    pub fn invocation_uuid(&self) -> InvocationUuid {
        self.inner
    }

    pub fn to_bytes(self) -> EncodedInvocationId {
        let mut buf = EncodedInvocationId::default();
        self.encode_raw_bytes(&mut buf);
        buf
    }

    /// Returns the number of bytes written to the buffer
    ///
    /// The buffer must be at least `InvocationId::RAW_BYTES_LEN` bytes long.
    pub fn encode_raw_bytes(&self, buf: &mut [u8]) -> usize {
        let pk = self.partition_key.to_be_bytes();
        let uuid = self.inner.to_bytes();

        buf[..size_of::<PartitionKey>()].copy_from_slice(&pk);
        buf[size_of::<PartitionKey>()..].copy_from_slice(&uuid);
        pk.len() + uuid.len()
    }

    /// Generate random seed to feed RNG in SDKs.
    pub fn to_random_seed(self) -> u64 {
        use std::hash::{DefaultHasher, Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        self.to_bytes().hash(&mut hasher);
        hasher.finish()
    }

    /// Generate random seed combining the invocation id with wal record time.
    pub fn to_random_seed_with_wal_record_time(self, wal_record_time: u64) -> u64 {
        let uuid: u128 = self.inner.into();
        let uuid_lo = uuid as u64;
        let uuid_hi = (uuid >> 64) as u64;

        // To avoid collapsing entropy, we rotate wal record time and uuid parts (which might contain timestamp, which might be close to wal record time)
        let mut mixed = uuid_hi ^ uuid_lo.rotate_left(21) ^ wal_record_time.rotate_left(43);

        // Uses xoshiro from Vigna https://docs.rs/xoshiro/latest/src/xoshiro/splitmix64.rs.html#17-19
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d049bb133111eb);
        mixed ^ (mixed >> 31)
    }
}

impl From<InvocationId> for Bytes {
    fn from(value: InvocationId) -> Self {
        Bytes::copy_from_slice(&value.to_bytes())
    }
}

impl ResourceId for InvocationId {
    const RAW_BYTES_LEN: usize = size_of::<PartitionKey>() + InvocationUuid::RAW_BYTES_LEN;
    const RESOURCE_TYPE: IdResourceType = IdResourceType::Invocation;

    type StrEncodedLen = generic_array::ConstArrayLength<
        // prefix + separator + version + suffix
        {
            Self::RESOURCE_TYPE.as_str().len()
                // separator + version
                + 2
                + base62_max_length_for_type::<PartitionKey>()
                + base62_max_length_for_type::<u128>()
        },
    >;

    fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>) {
        encoder.push_u64(self.partition_key);
        encoder.push_u128(self.inner.0);
    }
}

impl TryFrom<&[u8]> for InvocationId {
    type Error = IdDecodeError;

    fn try_from(encoded_id: &[u8]) -> Result<Self, Self::Error> {
        if encoded_id.len() < size_of::<EncodedInvocationId>() {
            return Err(IdDecodeError::Length);
        }
        let buf: [u8; InvocationId::RAW_BYTES_LEN] =
            encoded_id.try_into().map_err(|_| IdDecodeError::Length)?;
        Ok(buf.into())
    }
}

impl From<EncodedInvocationId> for InvocationId {
    fn from(encoded_id: EncodedInvocationId) -> Self {
        // This optimizes nicely by the compiler. We unwrap because array length is guaranteed to
        // fit both services according to EncodedInvocatioId type definition.
        let partition_key_bytes = encoded_id[..size_of::<PartitionKey>()].try_into().unwrap();
        let partition_key = PartitionKey::from_be_bytes(partition_key_bytes);

        let offset = size_of::<PartitionKey>();
        let inner_id_bytes = encoded_id[offset..offset + InvocationUuid::RAW_BYTES_LEN]
            .try_into()
            .unwrap();
        let inner = InvocationUuid::from_bytes(inner_id_bytes);

        Self {
            partition_key,
            inner,
        }
    }
}

impl WithPartitionKey for InvocationId {
    fn partition_key(&self) -> PartitionKey {
        self.partition_key
    }
}

impl Display for InvocationId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        // encode the id such that it is possible to do a string prefix search for a
        // partition key using the first 17 characters.
        let mut encoder = IdEncoder::new();
        self.push_to_encoder(&mut encoder);
        f.write_str(encoder.as_str())
    }
}

impl FromStr for InvocationId {
    type Err = IdDecodeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let mut decoder = IdDecoder::new(input)?;
        // Ensure we are decoding the right type
        if decoder.resource_type != Self::RESOURCE_TYPE {
            return Err(IdDecodeError::TypeMismatch);
        }

        // partition key (u64)
        let partition_key: PartitionKey = decoder.cursor.decode_next()?;

        // ulid (u128)
        let raw_ulid: u128 = decoder.cursor.decode_next()?;
        let inner = InvocationUuid::from(raw_ulid);

        if decoder.cursor.remaining() != 0 {
            return Err(IdDecodeError::Length);
        }

        Ok(Self {
            partition_key,
            inner,
        })
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for InvocationId {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        <String as schemars::JsonSchema>::schema_name()
    }

    fn json_schema(g: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <String as schemars::JsonSchema>::json_schema(g)
    }
}

#[derive(
    Eq, Hash, PartialEq, Clone, Debug, bilrost::Message, serde::Serialize, serde::Deserialize,
)]
pub struct IdempotencyId {
    /// Identifies the invoked service
    #[bilrost(1)]
    pub service_name: ByteString,
    /// Service key, if any
    #[bilrost(2)]
    pub service_key: Option<ByteString>,
    /// Identifies the invoked service handler
    #[bilrost(3)]
    pub service_handler: ByteString,
    /// The user supplied idempotency_key
    #[bilrost(4)]
    pub idempotency_key: ByteString,
    /// Optional scope for vqueue partitioning
    #[bilrost(5)]
    pub scope: Option<Scope>,

    #[bilrost(6)]
    partition_key: PartitionKey,
}

impl IdempotencyId {
    pub fn new(
        service_name: ByteString,
        service_key: Option<ByteString>,
        service_handler: ByteString,
        idempotency_key: ByteString,
        scope: Option<Scope>,
    ) -> Self {
        // When scoped, the partition key comes from the scope.
        // Otherwise:
        // * For services without key, the partition key is the hash(idempotency key).
        // * For services with key, the partition key is the hash(service key).
        let partition_key = scope
            .as_ref()
            .map(|s| s.partition_key())
            .or_else(|| {
                deterministic_partition_key(
                    &service_name,
                    service_key.as_ref().map(|bs| bs.as_ref()),
                    Some(&idempotency_key),
                )
            })
            .expect("A deterministic partition key can always be generated for idempotency id");

        Self {
            service_name,
            service_key,
            service_handler,
            idempotency_key,
            scope,
            partition_key,
        }
    }

    pub fn combine(
        invocation_id: InvocationId,
        invocation_target: &InvocationTarget,
        idempotency_key: ByteString,
    ) -> Self {
        IdempotencyId {
            service_name: invocation_target.service_name().clone(),
            service_key: invocation_target.key().cloned(),
            service_handler: invocation_target.handler_name().clone(),
            idempotency_key,
            scope: invocation_target.scope().cloned(),
            partition_key: invocation_id.partition_key(),
        }
    }
}

impl WithPartitionKey for IdempotencyId {
    fn partition_key(&self) -> PartitionKey {
        self.partition_key
    }
}

/// Incremental id defining the service revision.
pub type ServiceRevision = u32;

pub mod partitioner {
    use super::{PARTITION_KEY_HASHER, PartitionKey};

    use std::hash::{Hash, Hasher};

    /// Computes the [`PartitionKey`] based on xxh3 hashing.
    pub struct HashPartitioner;

    impl HashPartitioner {
        pub fn compute_partition_key(value: impl Hash) -> PartitionKey {
            PARTITION_KEY_HASHER.with_borrow_mut(|hasher| {
                value.hash(hasher);
                let key = hasher.finish();
                hasher.reset();
                key
            })
        }
    }
}

#[derive(Eq, Hash, PartialEq, Clone, Copy, Debug)]
pub struct JournalEntryId {
    invocation_id: InvocationId,
    journal_index: EntryIndex,
}

impl JournalEntryId {
    pub const fn from_parts(invocation_id: InvocationId, journal_index: EntryIndex) -> Self {
        Self {
            invocation_id,
            journal_index,
        }
    }

    pub fn journal_index(&self) -> EntryIndex {
        self.journal_index
    }
}

impl From<(InvocationId, EntryIndex)> for JournalEntryId {
    fn from(value: (InvocationId, EntryIndex)) -> Self {
        Self::from_parts(value.0, value.1)
    }
}

impl WithPartitionKey for JournalEntryId {
    fn partition_key(&self) -> PartitionKey {
        self.invocation_id.partition_key()
    }
}

impl WithInvocationId for JournalEntryId {
    fn invocation_id(&self) -> InvocationId {
        self.invocation_id
    }
}

#[derive(Debug, Clone, PartialEq, serde_with::SerializeDisplay, serde_with::DeserializeFromStr)]
pub struct LambdaARN {
    arn: Arc<str>,
    region: std::ops::Range<u32>,
}

// This is only needed for the bilrost implementation below
// but it creates an invalid LambdaARN that should not be used
// as a value.
// todo(azmy): Drop the default implementation
impl Default for LambdaARN {
    fn default() -> Self {
        Self {
            arn: Arc::from(""),
            region: 0..0,
        }
    }
}
bilrost_as_display_from_str!(LambdaARN);

impl LambdaARN {
    pub fn region(&self) -> &str {
        &self.arn[(self.region.start as usize)..(self.region.end as usize)]
    }
}

#[cfg(feature = "schemars")]
impl schemars::JsonSchema for LambdaARN {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "LambdaARN".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
        })
    }
}

#[cfg(feature = "utoipa-schema")]
mod utoipa_schema {
    use crate::identifiers::{InvocationId, LambdaARN};
    use std::borrow::Cow;
    use utoipa::openapi::{Object, RefOr, Schema, Type};
    use utoipa::{PartialSchema, ToSchema};

    impl ToSchema for LambdaARN {
        fn name() -> Cow<'static, str> {
            "LambdaARN".into()
        }
    }

    impl PartialSchema for LambdaARN {
        fn schema() -> RefOr<Schema> {
            Schema::Object(Object::builder().schema_type(Type::String).build()).into()
        }
    }

    impl ToSchema for InvocationId {
        fn name() -> Cow<'static, str> {
            "InvocationId".into()
        }
    }

    impl PartialSchema for InvocationId {
        fn schema() -> RefOr<Schema> {
            String::schema()
        }
    }
}

impl Display for LambdaARN {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.arn.fmt(f)
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum InvalidLambdaARN {
    #[error("A qualified ARN must have 8 components delimited by `:`")]
    InvalidFormat,
    #[error(
        "A qualified ARN needs a version or alias suffix. If you want to use the unpublished version, provide $LATEST and make sure your shell doesn't treat it as a variable"
    )]
    MissingVersionSuffix,
    #[error("First component of the ARN must be `arn`")]
    InvalidPrefix,
    #[error("ARN must refer to a `function` resource")]
    InvalidResourceType,
    #[error(
        "Partition, service, region, account ID, function name and version must all be non-empty"
    )]
    InvalidComponent,
    #[error("ARN must be for the lambda service")]
    InvalidService,
    #[error("Could not create valid URI for this ARN; likely malformed")]
    InvalidURI,
}

impl FromStr for LambdaARN {
    type Err = InvalidLambdaARN;

    fn from_str(arn: &str) -> Result<Self, Self::Err> {
        let mut split = arn.splitn(8, ':');
        let invalid_format = || InvalidLambdaARN::InvalidFormat;
        let prefix = split.next().ok_or_else(invalid_format)?;
        let partition = split.next().ok_or_else(invalid_format)?;
        let service = split.next().ok_or_else(invalid_format)?;
        let region = split.next().ok_or_else(invalid_format)?;
        let account_id = split.next().ok_or_else(invalid_format)?;
        let resource_type = split.next().ok_or_else(invalid_format)?;
        let name = split.next().ok_or_else(invalid_format)?;
        let version = split.next().ok_or(InvalidLambdaARN::MissingVersionSuffix)?;

        if prefix != "arn" {
            return Err(InvalidLambdaARN::InvalidPrefix);
        }
        if resource_type != "function" {
            return Err(InvalidLambdaARN::InvalidResourceType);
        }
        if service != "lambda" {
            return Err(InvalidLambdaARN::InvalidService);
        }
        if partition.is_empty() || region.is_empty() || account_id.is_empty() || name.is_empty() {
            return Err(InvalidLambdaARN::InvalidComponent);
        }

        if version.is_empty() {
            // special case this common mistake
            return Err(InvalidLambdaARN::MissingVersionSuffix);
        }

        // arn:<partition>:lambda:<region>:
        //                        ^       ^
        let region_start = 3 + 1 + (partition.len() as u32) + 1 + 6 + 1;
        let region_end = region_start + (region.len() as u32);
        let lambda = Self {
            arn: Arc::<str>::from(arn),
            region: region_start..region_end,
        };

        Ok(lambda)
    }
}

/// Generate an identifier backed by ULID.
///
/// This generates the Id struct and some associated methods: `new`, `from_parts`, `from_slice`, `from_bytes`, `to_bytes`,
/// plus implements `Default`, `Display`, `Debug`, `FromStr`, `JsonSchema` and `TimestampAwareId`.
///
/// To use:
///
/// ```ignore
/// ulid_backed_id!(MyResource);
/// ```
///
/// If the resource has an associated [`ResourceId`]:
///
/// ```ignore
/// ulid_backed_id!(MyResource @with_resource_id);
/// ```
///
/// The difference between the two will be the usage of ResourceId for serde and string representations.
macro_rules! ulid_backed_id {
    ($res_name:ident) => {
        ulid_backed_id!(@common $res_name);

        paste::paste! {
            impl fmt::Display for [< $res_name Id >] {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    fmt::Display::fmt(&self.0, f)
                }
            }

            impl FromStr for [< $res_name Id >] {
                type Err = ulid::DecodeError;

                fn from_str(s: &str) -> Result<Self, Self::Err> {
                    Ok(Self(Ulid::from_string(s)?))
                }
            }
        }
    };
    ($res_name:ident @with_resource_id) => {
        ulid_backed_id!(@common $res_name);

        paste::paste! {
            impl ResourceId for [< $res_name Id >] {
                const RAW_BYTES_LEN: usize = size_of::<Ulid>();
                const RESOURCE_TYPE: IdResourceType = IdResourceType::$res_name;

                type StrEncodedLen = ::generic_array::ConstArrayLength<
                    // prefix + separator + version + suffix
                    { Self::RESOURCE_TYPE.as_str().len() + 2 + base62_max_length_for_type::<u128>() },
                >;

                fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>) {
                    let raw: u128 = self.0.into();
                    encoder.push_u128(raw);
                }
            }

            impl FromStr for [< $res_name Id >] {
                type Err = IdDecodeError;

                fn from_str(input: &str) -> Result<Self, Self::Err> {
                    let mut decoder = IdDecoder::new(input)?;
                    // Ensure we are decoding the correct resource type
                    if decoder.resource_type != Self::RESOURCE_TYPE {
                        return Err(IdDecodeError::TypeMismatch);
                    }

                    // ulid (u128)
                    let raw_ulid: u128 = decoder.cursor.decode_next()?;
                    if decoder.cursor.remaining() > 0 {
                        return Err(IdDecodeError::Length);
                    }

                    Ok(Self::from(raw_ulid))
                }
            }

            impl fmt::Display for [< $res_name Id >] {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    let mut encoder = IdEncoder::new();
                    self.push_to_encoder(&mut encoder);
                    f.write_str(encoder.as_str())
                }
            }
        }
    };
    (@common $res_name:ident) => {
        paste::paste! {
            #[derive(
                PartialEq,
                Eq,
                Clone,
                Copy,
                Hash,
                PartialOrd,
                Ord,
                serde_with::SerializeDisplay,
                serde_with::DeserializeFromStr,
                ::restate_encoding::BilrostAs
            )]
            #[bilrost_as([< $res_name IdMessage >])]
            #[cfg_attr(feature = "utoipa-schema", derive(::utoipa::ToSchema))]
            #[cfg_attr(feature = "utoipa-schema", schema(value_type = String))]
            pub struct [< $res_name Id >](pub(crate) Ulid);

            impl [< $res_name Id >] {
                pub fn new() -> Self {
                    Self(Ulid::generate())
                }

                pub const fn from_parts(timestamp_ms: u64, random: u128) -> Self {
                    Self(Ulid::from_parts(timestamp_ms, random))
                }

                pub fn from_slice(b: &[u8]) -> Result<Self, IdDecodeError> {
                    let ulid = Ulid::from_bytes(b.try_into().map_err(|_| IdDecodeError::Length)?);
                    debug_assert!(!ulid.is_nil());
                    Ok(Self(ulid))
                }

                pub fn from_bytes(bytes: [u8; 16]) -> Self {
                    let ulid = Ulid::from_bytes(bytes);
                    debug_assert!(!ulid.is_nil());
                    Self(ulid)
                }

                pub fn to_bytes(self) -> [u8; 16] {
                    self.0.to_bytes()
                }
            }

            impl Default for [< $res_name Id >] {
                fn default() -> Self {
                    Self::new()
                }
            }

            impl TimestampAwareId for [< $res_name Id >] {
                fn timestamp(&self) -> MillisSinceEpoch {
                    self.0.timestamp_ms().into()
                }
            }

            impl fmt::Debug for [< $res_name Id >] {
                fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
                    // use the same formatting for debug and display to show a consistent representation
                    fmt::Display::fmt(self, f)
                }
            }

            impl From<u128> for [< $res_name Id >] {
                fn from(value: u128) -> Self {
                    Self(Ulid::from(value))
                }
            }

            #[cfg(feature = "schemars")]
            impl schemars::JsonSchema for [< $res_name Id >] {
                fn schema_name() -> std::borrow::Cow<'static, str> {
                    <String as schemars::JsonSchema>::schema_name()
                }

                fn json_schema(g: &mut schemars::SchemaGenerator) -> schemars::Schema {
                    <String as schemars::JsonSchema>::json_schema(g)
                }
            }

            #[derive(::bilrost::Message)]
            struct [< $res_name IdMessage >](::restate_encoding::U128);

            impl From<&[< $res_name Id >]> for [< $res_name IdMessage >] {
                fn from(value: &[< $res_name Id >]) -> Self {
                    Self(u128::from(value.0).into())
                }
            }

            impl From<[< $res_name IdMessage >]> for [< $res_name Id >] {
                fn from(value: [< $res_name IdMessage >]) -> Self {
                    Self(u128::from(value.0).into())
                }
            }
        }
    };
}

ulid_backed_id!(Deployment @with_resource_id);
ulid_backed_id!(Subscription @with_resource_id);
ulid_backed_id!(PartitionProcessorRpcRequest);
ulid_backed_id!(Snapshot @with_resource_id);

partitioned::partitioned_resource_id!(
    /// StateMutation request identifier
    StateMutation
);

impl SnapshotId {
    pub const INVALID: Self = Self::from_parts(0, 0);
}

#[derive(
    Debug, Clone, PartialEq, Eq, serde_with::SerializeDisplay, serde_with::DeserializeFromStr,
)]
pub struct AwakeableIdentifier {
    invocation_id: InvocationId,
    entry_index: EntryIndex,
}

impl ResourceId for AwakeableIdentifier {
    const RAW_BYTES_LEN: usize = InvocationId::RAW_BYTES_LEN + size_of::<EntryIndex>();
    const RESOURCE_TYPE: IdResourceType = IdResourceType::Awakeable;

    type StrEncodedLen = ::generic_array::ConstArrayLength<
        // prefix + separator + version + suffix (38 chars)
        {
            Self::RESOURCE_TYPE.as_str().len()
                + 2
                + base64::encoded_len(
                    size_of::<EncodedInvocationId>() + size_of::<EntryIndex>(),
                    false,
                )
                .expect("awakeable id is far from usize limit")
        },
    >;

    /// We use a custom strategy for awakeable identifiers since they need to be encoded as base64
    /// for wider language support.
    fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>) {
        let mut input_buf = [0u8; Self::RAW_BYTES_LEN];
        let pos = self
            .invocation_id
            .encode_raw_bytes(&mut input_buf[..InvocationId::RAW_BYTES_LEN]);
        input_buf[pos..].copy_from_slice(&self.entry_index.to_be_bytes());

        let written = restate_base64_util::URL_SAFE
            .encode_slice(input_buf, encoder.remaining_mut())
            .expect("base64 encoding succeeds for system-generated ids");
        encoder.advance(written);
    }
}

impl AwakeableIdentifier {
    pub fn new(invocation_id: InvocationId, entry_index: EntryIndex) -> Self {
        Self {
            invocation_id,
            entry_index,
        }
    }

    pub fn into_inner(self) -> (InvocationId, EntryIndex) {
        (self.invocation_id, self.entry_index)
    }
}

impl FromStr for AwakeableIdentifier {
    type Err = IdDecodeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let decoder = IdDecoder::new(input)?;
        // Ensure we are decoding the right type
        if decoder.resource_type != Self::RESOURCE_TYPE {
            return Err(IdDecodeError::TypeMismatch);
        }
        let remaining = decoder.cursor.take_remaining()?;

        let buffer = restate_base64_util::URL_SAFE
            .decode(remaining)
            .map_err(|_| IdDecodeError::Codec)?;

        if buffer.len() != size_of::<EncodedInvocationId>() + size_of::<EntryIndex>() {
            return Err(IdDecodeError::Length);
        }

        let invocation_id: InvocationId =
            InvocationId::from_slice(&buffer[..size_of::<EncodedInvocationId>()])?;
        let entry_index = EntryIndex::from_be_bytes(
            buffer[size_of::<EncodedInvocationId>()..]
                .try_into()
                // Unwrap is safe because we check the size above.
                .unwrap(),
        );

        Ok(Self {
            invocation_id,
            entry_index,
        })
    }
}

impl Display for AwakeableIdentifier {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        // encode the id such that it is possible to do a string prefix search for a
        // partition key using the first 17 characters.
        let mut encoder = IdEncoder::new();
        self.push_to_encoder(&mut encoder);
        f.write_str(encoder.as_str())
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, serde_with::SerializeDisplay, serde_with::DeserializeFromStr,
)]
pub struct ExternalSignalIdentifier {
    invocation_id: InvocationId,
    signal_index: u32,
}

impl ResourceId for ExternalSignalIdentifier {
    const RAW_BYTES_LEN: usize = size_of::<EncodedInvocationId>() + size_of::<EntryIndex>();
    const RESOURCE_TYPE: IdResourceType = IdResourceType::Signal;

    type StrEncodedLen = ::generic_array::ConstArrayLength<
        // prefix + separator + version + suffix (38 chars)
        {
            Self::RESOURCE_TYPE.as_str().len()
                + 2
                + base64::encoded_len(
                    size_of::<EncodedInvocationId>() + size_of::<EntryIndex>(),
                    false,
                )
                .expect("awakeable id is far from usize limit")
        },
    >;

    /// We use a custom strategy for awakeable identifiers since they need to be encoded as base64
    /// for wider language support.
    fn push_to_encoder(&self, encoder: &mut IdEncoder<Self>) {
        let mut input_buf = [0u8; Self::RAW_BYTES_LEN];
        let pos = self
            .invocation_id
            .encode_raw_bytes(&mut input_buf[..InvocationId::RAW_BYTES_LEN]);
        input_buf[pos..].copy_from_slice(&self.signal_index.to_be_bytes());

        let written = restate_base64_util::URL_SAFE
            .encode_slice(input_buf, encoder.remaining_mut())
            .expect("base64 encoding succeeds for system-generated ids");
        encoder.advance(written);
    }
}

impl ExternalSignalIdentifier {
    pub fn new(invocation_id: InvocationId, signal_index: u32) -> Self {
        Self {
            invocation_id,
            signal_index,
        }
    }

    pub fn into_inner(self) -> (InvocationId, SignalId) {
        (self.invocation_id, SignalId::for_index(self.signal_index))
    }
}

impl FromStr for ExternalSignalIdentifier {
    type Err = IdDecodeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let decoder = IdDecoder::new(input)?;
        // Ensure we are decoding the right type
        if decoder.resource_type != Self::RESOURCE_TYPE {
            return Err(IdDecodeError::TypeMismatch);
        }
        let remaining = decoder.cursor.take_remaining()?;

        let buffer = restate_base64_util::URL_SAFE
            .decode(remaining)
            .map_err(|_| IdDecodeError::Codec)?;

        if buffer.len() != size_of::<EncodedInvocationId>() + size_of::<EntryIndex>() {
            return Err(IdDecodeError::Length);
        }

        let invocation_id: InvocationId =
            InvocationId::from_slice(&buffer[..size_of::<EncodedInvocationId>()])?;
        let signal_index = u32::from_be_bytes(
            buffer[size_of::<EncodedInvocationId>()..]
                .try_into()
                // Unwrap is safe because we check the size above.
                .unwrap(),
        );

        Ok(Self {
            invocation_id,
            signal_index,
        })
    }
}

impl Display for ExternalSignalIdentifier {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut encoder = IdEncoder::new();
        self.push_to_encoder(&mut encoder);
        f.write_str(encoder.as_str())
    }
}

impl WithInvocationId for ExternalSignalIdentifier {
    fn invocation_id(&self) -> InvocationId {
        self.invocation_id
    }
}

#[cfg(any(test, feature = "test-util"))]
mod mocks {
    use super::*;

    use rand::distr::{Alphanumeric, SampleString};

    impl InvocationUuid {
        pub fn mock_generate(invocation_target: &InvocationTarget) -> Self {
            InvocationUuid::generate(invocation_target, None)
        }

        pub fn mock_random() -> Self {
            InvocationUuid::mock_generate(&InvocationTarget::mock_service())
        }
    }

    impl InvocationId {
        pub fn mock_generate(invocation_target: &InvocationTarget) -> Self {
            InvocationId::generate(invocation_target, None)
        }

        pub fn mock_random() -> Self {
            Self::from_parts(
                rand::rng().sample::<PartitionKey, _>(rand::distr::StandardUniform),
                InvocationUuid::mock_random(),
            )
        }
    }

    impl ServiceId {
        pub fn mock_random() -> Self {
            Self::new(
                None,
                Alphanumeric.sample_string(&mut rand::rng(), 8),
                Alphanumeric.sample_string(&mut rand::rng(), 16),
            )
        }

        pub const fn from_static(
            partition_key: PartitionKey,
            service_name: &'static str,
            service_key: &'static str,
        ) -> Self {
            Self {
                service_name: ByteString::from_static(service_name),
                key: ByteString::from_static(service_key),
                partition_key,
                scope: None,
            }
        }
    }

    impl IdempotencyId {
        pub const fn unkeyed(
            partition_key: PartitionKey,
            service_name: &'static str,
            service_handler: &'static str,
            idempotency_key: &'static str,
        ) -> Self {
            Self {
                service_name: ByteString::from_static(service_name),
                service_key: None,
                service_handler: ByteString::from_static(service_handler),
                idempotency_key: ByteString::from_static(idempotency_key),
                scope: None,
                partition_key,
            }
        }

        pub fn mock_random() -> Self {
            Self::new(
                Alphanumeric.sample_string(&mut rand::rng(), 8).into(),
                Some(Alphanumeric.sample_string(&mut rand::rng(), 16).into()),
                Alphanumeric.sample_string(&mut rand::rng(), 8).into(),
                Alphanumeric.sample_string(&mut rand::rng(), 8).into(),
                None,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::{HashMap, HashSet};

    use crate::invocation::VirtualObjectHandlerType;
    use rand::distr::{Alphanumeric, SampleString};

    #[test]
    fn service_id_and_invocation_id_partition_key_should_match() {
        let invocation_target = InvocationTarget::virtual_object(
            "MyService",
            "MyKey",
            "MyMethod",
            VirtualObjectHandlerType::Exclusive,
        );
        let invocation_id = InvocationId::mock_generate(&invocation_target);

        assert_eq!(
            invocation_id.partition_key(),
            invocation_target
                .as_keyed_service_id()
                .unwrap()
                .partition_key()
        );
    }

    #[test]
    fn roundtrip_invocation_id() {
        let target = InvocationTarget::mock_service();
        for uuid in [
            InvocationUuid::from_u128(0),
            InvocationUuid::mock_generate(&target),
        ] {
            assert_eq!(InvocationUuid::from_slice(&uuid.to_bytes()).unwrap(), uuid);
            let expected = InvocationId::from_parts(92, uuid);
            assert_eq!(
                expected,
                InvocationId::from_slice(&expected.to_bytes()).unwrap()
            );
        }
    }

    #[test]
    fn invocation_codec_capacity() {
        assert_eq!(38, InvocationId::str_encoded_len())
    }

    #[test]
    fn roundtrip_invocation_id_str() {
        // torture test (poor's man property check test)
        for _ in 0..100000 {
            let expected = InvocationId::mock_random();
            let serialized = expected.to_string();
            assert_eq!(38, serialized.len(), "{serialized} => {expected:?}");
            let parsed = InvocationId::from_str(&serialized).unwrap();
            assert_eq!(expected, parsed, "serialized: {serialized}");
        }
    }

    #[test]
    fn bad_invocation_id_str() {
        let bad_strs = [
            ("", IdDecodeError::Length),
            (
                "mxvgUOrwIb8cYrGPHkAAKSKY3O!6IEy_g",
                IdDecodeError::UnrecognizedType("mxvgUOrwIb8cYrGPHkAAKSKY3O!6IEy".to_string()),
            ),
            ("mxvgUOrwIb8", IdDecodeError::Format),
            (
                "inv_ub23411ba", // wrong version
                IdDecodeError::Version,
            ),
            ("inv_1b234d1ba", IdDecodeError::Length),
        ];

        for (bad, error) in bad_strs {
            assert_eq!(
                error,
                InvocationId::from_str(bad).unwrap_err(),
                "invocation id: '{bad}' fails with {error}"
            )
        }
    }

    #[test]
    fn roundtrip_lambda_arn() {
        let good = "arn:aws:lambda:eu-central-1:1234567890:function:e2e-node-services:version";

        let expected = LambdaARN::from_str(good).unwrap();
        let parsed = expected.to_string();

        assert_eq!(good, parsed);
        assert_eq!("eu-central-1", expected.region());
    }

    #[test]
    fn missing_version_lambda_arn() {
        for bad in [
            "arn:aws:lambda:eu-central-1:1234567890:function:e2e-node-services",
            "arn:aws:lambda:eu-central-1:1234567890:function:e2e-node-services:",
        ] {
            assert_eq!(
                LambdaARN::from_str(bad).unwrap_err(),
                InvalidLambdaARN::MissingVersionSuffix
            );
        }
    }

    #[test]
    fn deterministic_invocation_id_for_idempotent_request() {
        let invocation_target = InvocationTarget::mock_service();
        let idempotent_key = Alphanumeric.sample_string(&mut rand::rng(), 16);

        assert_eq!(
            InvocationId::generate(&invocation_target, Some(&idempotent_key)),
            InvocationId::generate(&invocation_target, Some(&idempotent_key))
        );
    }

    /// An invocation with an idempotency key has one of its candidate IDs, whatever its target,
    /// and an unscoped one without a key whatever the cluster's sharding of idempotent
    /// invocations: unsharded, hashed or evenly spaced buckets.
    #[test]
    fn idempotent_invocations_are_among_their_candidates() {
        let scope = Scope::try_non_interned("tenant").unwrap();
        let targets = [
            InvocationTarget::service("Svc", "run"),
            InvocationTarget::service("Svc", "run").with_scope(Some(scope.clone())),
            InvocationTarget::virtual_object(
                "Obj",
                "k",
                "add",
                VirtualObjectHandlerType::Exclusive,
            ),
            InvocationTarget::workflow("Wf", "k", "run", WorkflowHandlerType::Workflow),
            InvocationTarget::workflow("Wf", "k", "get", WorkflowHandlerType::Shared)
                .with_scope(Some(scope)),
        ];
        for target in targets {
            let candidates = InvocationId::idempotent_candidates(
                target.scope(),
                target.service_name(),
                target.key().map(|key| key.as_ref()),
                target.handler_name(),
                "ik-1",
            );
            let id = InvocationId::generate(&target, Some("ik-1"));
            assert!(
                candidates.contains(&id),
                "{target}: {id} not in {candidates:?}"
            );
            if target.scope().is_none() && target.key().is_none() {
                let bucket = partitioner::HashPartitioner::compute_partition_key("ik-1")
                    % UNSCOPED_SERVICE_PARTITION_KEY_FANOUT;
                for sharded in [
                    hashed_service_bucket_key("Svc", bucket),
                    evenly_spaced_service_bucket_key("Svc", bucket),
                ] {
                    let id = InvocationId::from_parts(sharded, id.invocation_uuid());
                    assert!(candidates.contains(&id), "{target}: sharded {id}");
                }
            }
        }
    }

    /// The UUIDs that idempotency keys and workflow runs derive deduplicate requests across
    /// versions: a request retried after an upgrade must find the invocation an older version
    /// created. These values were computed independently of this code, from the hash's layout:
    /// SHA-256 of the prefix, then a `,` before each part, scope first when there is one.
    #[test]
    fn deterministic_uuids_never_change() {
        let scope = Scope::try_non_interned("tenant").unwrap();
        let workflow =
            || InvocationTarget::workflow("Wf", "k", "run", WorkflowHandlerType::Workflow);
        for (target, idempotency_key, expected) in [
            (
                InvocationTarget::service("Svc", "run"),
                Some("ik-1"),
                0x6f190f2516ada0544a82de51db332810,
            ),
            (
                InvocationTarget::virtual_object(
                    "Obj",
                    "k",
                    "add",
                    VirtualObjectHandlerType::Exclusive,
                ),
                Some("ik-1"),
                0x23a8058a4b1b24f1a756c9884bbece24,
            ),
            (
                InvocationTarget::service("Svc", "run").with_scope(Some(scope.clone())),
                Some("ik-1"),
                0x021df117f2f18e1788b4a7979580a5ec,
            ),
            // A workflow's run ignores the idempotency key.
            (workflow(), None, 0x9b7d90f6828210f15131942ee99b4cf7),
            (workflow(), Some("ik-1"), 0x9b7d90f6828210f15131942ee99b4cf7),
            (
                workflow().with_scope(Some(scope.clone())),
                None,
                0xa57cd22bb2d6cf0f7ffa9ead653575ca,
            ),
        ] {
            assert_eq!(
                InvocationUuid::generate(&target, idempotency_key),
                InvocationUuid::from_u128(expected),
                "{target} {idempotency_key:?}"
            );
        }
    }

    #[test]
    fn deterministic_invocation_id_for_workflow_request() {
        let invocation_target = InvocationTarget::mock_workflow();

        assert_eq!(
            InvocationId::mock_generate(&invocation_target),
            InvocationId::mock_generate(&invocation_target)
        );
    }

    #[test]
    fn unscoped_service_invocations_use_consistent_bounded_partition_key_set() {
        fn service_partition_key_set(service_name: &ByteString) -> HashSet<PartitionKey> {
            (0..UNSCOPED_SERVICE_PARTITION_KEY_FANOUT)
                .map(|bucket| evenly_spaced_service_bucket_key(service_name, bucket))
                .collect()
        }

        let invocation_target = InvocationTarget::service("MyService", "MyMethod");
        let expected_keys = service_partition_key_set(invocation_target.service_name());
        let expected_keys_recomputed = service_partition_key_set(invocation_target.service_name());

        assert_eq!(expected_keys, expected_keys_recomputed);

        assert_eq!(
            expected_keys.len(),
            UNSCOPED_SERVICE_PARTITION_KEY_FANOUT as usize
        );

        for _ in 0..512 {
            let partition_key = InvocationId::generate(&invocation_target, None).partition_key();
            assert!(expected_keys.contains(&partition_key));
        }
    }

    #[test]
    fn unscoped_services_have_different_partition_key_sets() {
        fn service_partition_key_set(service_name: &ByteString) -> HashSet<PartitionKey> {
            (0..UNSCOPED_SERVICE_PARTITION_KEY_FANOUT)
                .map(|bucket| unscoped_service_partition_key(service_name, bucket))
                .collect()
        }

        let service_a = InvocationTarget::service("ServiceA", "MyMethod");
        let service_b = InvocationTarget::service("ServiceB", "MyMethod");

        let service_a_keys = service_partition_key_set(service_a.service_name());
        let service_b_keys = service_partition_key_set(service_b.service_name());

        assert_eq!(
            service_a_keys.len(),
            UNSCOPED_SERVICE_PARTITION_KEY_FANOUT as usize
        );
        assert_eq!(
            service_b_keys.len(),
            UNSCOPED_SERVICE_PARTITION_KEY_FANOUT as usize
        );
        assert_ne!(service_a_keys, service_b_keys);
    }

    #[test]
    fn evenly_spaced_service_buckets_are_balanced_across_partitions() {
        use crate::Version;
        use crate::partition_table::{FindPartition, PartitionTable};

        let table = PartitionTable::with_equally_sized_partitions(Version::MIN, 48);
        let mut buckets_per_partition = HashMap::new();
        for key in (0..UNSCOPED_SERVICE_PARTITION_KEY_FANOUT)
            .map(|bucket| evenly_spaced_service_bucket_key("ServiceA", bucket))
        {
            *buckets_per_partition
                .entry(table.find_partition_id(key).unwrap())
                .or_insert(0) += 1;
        }
        assert_eq!(buckets_per_partition.len(), 48);
        // evenly distributed (512 / 48 = 10.666) so
        // expecting count to be in [10..11]
        assert!(
            buckets_per_partition
                .values()
                .all(|c| (10..=11).contains(c))
        );

        // Both mappings are persisted implicitly in the partition keys of idempotent
        // invocations and must never change.
        assert_eq!(
            evenly_spaced_service_bucket_key("MyService", 7),
            10444299664803143966
        );
        assert_eq!(
            hashed_service_bucket_key("MyService", 7),
            3506217243409608934
        );
    }

    #[test]
    fn subscription_id_format() {
        let a = SubscriptionId::new();
        assert!(a.timestamp().as_u64() > 0);
        let a_str = a.to_string();
        assert!(a_str.starts_with("sub_"));
    }

    #[test]
    fn subscription_roundtrip() {
        let a = SubscriptionId::new();
        let b: SubscriptionId = a.to_string().parse().unwrap();
        assert_eq!(a, b);
        assert_eq!(a.to_string(), b.to_string());
    }

    #[test]
    fn fixed_encoding_round_trips_leader_epoch() {
        use bilrost::{Message, OwnedMessage};

        #[derive(Debug, PartialEq, bilrost::Message)]
        struct EncodedLeaderEpoch {
            #[bilrost(tag(1), encoding(fixed))]
            value: LeaderEpoch,
        }

        let value = EncodedLeaderEpoch {
            value: LeaderEpoch::from(42),
        };
        let encoded = value.encode_to_bytes();

        assert_eq!(encoded.len(), 9);
        assert_eq!(EncodedLeaderEpoch::decode(encoded).unwrap(), value);
    }

    #[test]
    fn general_encoding_keeps_leader_epoch_varint() {
        use bilrost::{Message, OwnedMessage};

        #[derive(Debug, PartialEq, bilrost::Message)]
        struct EncodedLeaderEpoch {
            #[bilrost(tag(1))]
            value: LeaderEpoch,
        }

        let value = EncodedLeaderEpoch {
            value: LeaderEpoch::from(42),
        };
        let encoded = value.encode_to_bytes();

        assert_eq!(encoded.as_ref(), &[0x04, 42]);
        assert_eq!(EncodedLeaderEpoch::decode(encoded).unwrap(), value);
    }

    #[test]
    fn deployment_id_from_str() {
        let deployment_id = "dp_11nGQpCRmau6ypL82KH2TnP";
        let from_str_result = DeploymentId::from_str(deployment_id);
        assert!(from_str_result.is_ok());
        assert_eq!(
            from_str_result.unwrap().to_string(),
            deployment_id.to_string()
        );

        let deployment_id = "dp_11nGQpCRmau6ypL82KH2TnP123456";
        let from_str_result = DeploymentId::from_str(deployment_id);
        assert!(from_str_result.is_err());
        assert_eq!(from_str_result.unwrap_err(), IdDecodeError::Length);
    }

    #[test]
    fn roundtrip_awakeable_id() {
        let expected_invocation_id = InvocationId::mock_random();
        let expected_entry_index = 2_u32;

        let input_str = AwakeableIdentifier {
            invocation_id: expected_invocation_id,
            entry_index: expected_entry_index,
        }
        .to_string();
        dbg!(&input_str);

        let actual = AwakeableIdentifier::from_str(&input_str).unwrap();
        let (actual_invocation_id, actual_entry_index) = actual.into_inner();

        assert_eq!(expected_invocation_id, actual_invocation_id);
        assert_eq!(expected_entry_index, actual_entry_index);
    }

    #[test]
    fn roundtrip_signal_id() {
        let expected_invocation_id = InvocationId::mock_random();
        let expected_signal_index = 2_u32;

        let input_str = ExternalSignalIdentifier {
            invocation_id: expected_invocation_id,
            signal_index: expected_signal_index,
        }
        .to_string();
        dbg!(&input_str);

        let actual = ExternalSignalIdentifier::from_str(&input_str).unwrap();
        let (actual_invocation_id, actual_signal_id) = actual.into_inner();

        assert_eq!(expected_invocation_id, actual_invocation_id);
        assert_eq!(SignalId::for_index(expected_signal_index), actual_signal_id);
    }
}
