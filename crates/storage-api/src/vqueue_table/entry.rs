// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroU16;

use restate_clock::RoughTimestamp;
use restate_memory::NonZeroByteCount;
use restate_sharding::PartitionKey;
use restate_types::deployment::PinnedDeployment;
use restate_types::invocation::DeploymentAffinity;
use restate_types::vqueues::{CanonicalEntryId, EntryId, EntryKind, Seq};
use restate_util_string::{ReString, ToReString};

use super::Status;
use super::stats::EntryStatistics;

/// EntryKey uniquely identifies a vqueue entry within a vqueue stage.
///
/// The entry encodes the following information:
/// - HasLock: whether the entry holds a lock or not (serialized as inverted)
/// - RunAt: A rough timestamp for when the entry should be allowed to run
/// - Seq: A secondary ordering key that's inherited from the original entry's canonical
///   entry identity. The sequence number should be a monotonically increasing value unique
///   within a vqueue. Uniqueness is not critical between entries arriving from different
///   services but more critical for strands of entries where their relative ordering
///   needs to be preserved (e.g. sequential invocations on the same virtual object key
///   requested by the same caller/thread).
/// - EntryId: The entry identifier bytes (kind + 16-byte identifier), stored after the
///   ordering fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, bilrost::Message)]
pub struct EntryKey {
    #[bilrost(tag(1))]
    has_lock: bool,
    #[bilrost(tag(2), encoding(fixed))]
    run_at: RoughTimestamp,
    #[bilrost(tag(3), encoding(fixed))]
    seq: Seq,
    #[bilrost(tag(4))]
    entry_id: EntryId,
}

// Custom implementation to match the ordering in storage. Entries with has_lock come
// before those without.
impl Ord for EntryKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.has_lock
            .cmp(&other.has_lock)
            // Reverse the ordering so that locks come first
            .reverse()
            .then_with(|| self.run_at.cmp(&other.run_at))
            .then_with(|| self.seq.cmp(&other.seq))
            .then_with(|| self.entry_id.cmp(&other.entry_id))
    }
}

impl PartialOrd for EntryKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl EntryKey {
    ///  Creates a new entry key from the given components.
    ///
    /// The timestamp (run_at) is encoded in 63 bits.
    ///
    /// # Panics if `run_at` is larger than the maximum allowed value. Normal timestamps
    /// are safe to use.
    pub fn new(
        has_lock: bool,
        run_at: impl Into<RoughTimestamp>,
        seq: impl Into<Seq>,
        entry_id: impl Into<EntryId>,
    ) -> Self {
        let entry_id = entry_id.into();
        assert_ne!(
            entry_id.kind(),
            EntryKind::Unknown,
            "entry id kind must be known"
        );
        Self {
            has_lock,
            run_at: run_at.into(),
            seq: seq.into(),
            entry_id,
        }
    }

    pub const fn serialized_length_fixed() -> usize {
        // has-lock is 1 byte
        1
            // We encode the RoughTimestamp as u64 to support future higher-precision
            + std::mem::size_of::<u64>()
            + std::mem::size_of::<Seq>()
            + EntryId::serialized_length_fixed()
    }

    #[inline]
    pub const fn kind(&self) -> EntryKind {
        self.entry_id.kind()
    }

    #[inline]
    pub const fn seq(&self) -> Seq {
        self.seq
    }

    /// Returns the encoded run-at timestamp.
    #[inline]
    pub const fn run_at(&self) -> RoughTimestamp {
        self.run_at
    }

    #[inline]
    pub const fn entry_id(&self) -> &EntryId {
        &self.entry_id
    }

    pub const fn to_canonical_entry_id(self, partition_key: PartitionKey) -> CanonicalEntryId {
        CanonicalEntryId::new(self.entry_id.to_base_id(partition_key), self.seq)
    }

    /// Returns whether this key represents an entry that currently holds a lock.
    #[inline]
    pub fn has_lock(&self) -> bool {
        self.has_lock
    }

    #[inline]
    #[must_use]
    pub fn acquire_lock(self) -> Self {
        Self {
            has_lock: true,
            ..self
        }
    }

    #[inline]
    #[must_use]
    pub fn release_lock(self) -> Self {
        Self {
            has_lock: false,
            ..self
        }
    }

    /// If the input run_at is None, the current run_at remains unchanged
    #[inline]
    #[must_use]
    pub fn set_run_at(self, run_at: Option<RoughTimestamp>) -> Self {
        Self {
            run_at: run_at.unwrap_or(self.run_at),
            ..self
        }
    }
}

#[derive(Debug, Clone, bilrost::Message)]
pub struct EntryValue {
    /// Status is copied over from the entry status table when the last transition
    /// happened.
    #[bilrost(tag(1), encoding(fixed))]
    pub status: Status,
    #[bilrost(tag(2))]
    pub metadata: EntryMetadata,
    #[bilrost(tag(3))]
    pub stats: EntryStatistics,
}

/// Borrowing version of [`EntryValue`], for reading stage values without
/// copying the deployment.
///
/// NOTE: keep in sync with [`EntryValue`]
#[derive(Clone, bilrost::Message)]
pub struct EntryValueRef<'a> {
    #[bilrost(tag(1), encoding(fixed))]
    pub status: Status,
    #[bilrost(tag(2))]
    pub metadata: EntryMetadataRef<'a>,
    #[bilrost(tag(3))]
    pub stats: EntryStatistics,
}

/// The fields of a stored [`EntryValue`] that the vqueue scheduler keeps for an entry, and
/// hands on to the invoker with the entry's permit.
///
/// It decodes from an encoded [`EntryValue`], skipping the fields it doesn't declare: the
/// entry's statistics and its pinned deployment. The scheduler caches several entries for
/// every active vqueue of each partition it leads, so this type is kept small.
///
/// NOTE: keep the tags in sync with [`EntryValue`]
#[derive(Debug, Clone, Copy, PartialEq, Eq, bilrost::Message)]
pub struct SchedulerEntryValue {
    #[bilrost(tag(1), encoding(fixed))]
    pub status: Status,
    #[bilrost(tag(2))]
    pub metadata: SchedulerEntryMetadata,
}

// Guards the per-entry footprint of the scheduler's inbox caches.
const _: () = assert!(size_of::<SchedulerEntryValue>() == 12);

impl SchedulerEntryValue {
    pub const fn weight(&self) -> NonZeroU16 {
        // The reasoning here is to give queues that need to resume invocations more
        // priority than queues that need to start new ones.
        // Those weights are provisional and can be changed any time, do not make any
        // hard assumptions about them.
        let weight = if matches!(self.status, Status::New | Status::Scheduled) {
            2
        } else {
            1
        };

        // Safety: All values are positive numbers as shown in the match above.
        unsafe { NonZeroU16::new_unchecked(weight) }
    }
}

impl From<&EntryValue> for SchedulerEntryValue {
    #[inline]
    fn from(value: &EntryValue) -> Self {
        Self {
            status: value.status,
            metadata: SchedulerEntryMetadata::from(&value.metadata),
        }
    }
}

/// The fields of [`EntryMetadata`] that the vqueue scheduler and the invoker use.
///
/// The pinned deployment and `needed_memory` are left out: nothing reads them from a
/// scheduled entry, and `Option<NonZeroByteCount>` alone would double this type's size.
///
/// NOTE: keep the tags in sync with [`EntryMetadata`]
#[derive(Debug, Clone, Copy, Eq, Default, PartialEq, bilrost::Message)]
pub struct SchedulerEntryMetadata {
    #[bilrost(tag(3), encoding(fixed))]
    pub retry_attempts: u32,
    #[bilrost(tag(4), encoding(fixed))]
    pub retry_count_since_last_stored_command: u32,
}

impl From<&EntryMetadata> for SchedulerEntryMetadata {
    #[inline]
    fn from(value: &EntryMetadata) -> Self {
        Self {
            retry_attempts: value.retry_attempts,
            retry_count_since_last_stored_command: value.retry_count_since_last_stored_command,
        }
    }
}

/// The deployment that an entry needs.
#[derive(Debug, Clone, PartialEq, Eq, bilrost::Oneof)]
pub enum EntryDeployment {
    /// The invocation is pinned to this deployment.
    #[bilrost(1)]
    Pinned(ReString),
    /// The invocation isn't pinned to a deployment yet, and has an affinity to this one. Pinning
    /// the invocation replaces it.
    #[bilrost(5)]
    Affinity(ReString),
}

/// See [`EntryDeployment`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bilrost::Oneof)]
pub enum EntryDeploymentRef<'a> {
    #[bilrost(1)]
    Pinned(&'a str),
    #[bilrost(5)]
    Affinity(&'a str),
}

impl<'a> From<&'a EntryDeployment> for EntryDeploymentRef<'a> {
    #[inline]
    fn from(value: &'a EntryDeployment) -> Self {
        match value {
            EntryDeployment::Pinned(id) => Self::Pinned(id),
            EntryDeployment::Affinity(id) => Self::Affinity(id),
        }
    }
}

#[derive(Debug, Clone, Eq, Default, PartialEq, bilrost::Message)]
#[non_exhaustive]
pub struct EntryMetadataRef<'a> {
    #[bilrost(oneof(1, 5))]
    pub deployment: Option<EntryDeploymentRef<'a>>,
    // If set, this is the amount of memory the invocation seems to require to
    // run on the invoker side.
    #[bilrost(tag(2), encoding(fixed))]
    pub needed_memory: Option<NonZeroByteCount>,
    #[bilrost(tag(3), encoding(fixed))]
    pub retry_attempts: u32,
    #[bilrost(tag(4), encoding(fixed))]
    pub retry_count_since_last_stored_command: u32,
}

impl<'a> EntryMetadataRef<'a> {
    /// The deployment the entry is pinned to, if any.
    #[inline]
    pub fn pinned_deployment(&self) -> Option<&'a str> {
        match self.deployment {
            Some(EntryDeploymentRef::Pinned(id)) => Some(id),
            Some(EntryDeploymentRef::Affinity(_)) | None => None,
        }
    }

    /// The deployment the entry has an affinity to, if any, until it is pinned.
    #[inline]
    pub fn affinity_deployment(&self) -> Option<&'a str> {
        match self.deployment {
            Some(EntryDeploymentRef::Affinity(id)) => Some(id),
            Some(EntryDeploymentRef::Pinned(_)) | None => None,
        }
    }
}

impl<'a> From<&'a EntryMetadata> for EntryMetadataRef<'a> {
    #[inline]
    fn from(value: &'a EntryMetadata) -> Self {
        Self {
            deployment: value.deployment.as_ref().map(Into::into),
            needed_memory: value.needed_memory,
            retry_attempts: value.retry_attempts,
            retry_count_since_last_stored_command: value.retry_count_since_last_stored_command,
        }
    }
}

#[derive(Debug, Clone, Default, bilrost::Message)]
pub struct EntryMetadata {
    #[bilrost(oneof(1, 5))]
    pub deployment: Option<EntryDeployment>,
    // If set, this is the amount of memory the invocation seems to require to
    // run on the invoker side.
    #[bilrost(tag(2), encoding(fixed))]
    pub needed_memory: Option<NonZeroByteCount>,
    #[bilrost(tag(3), encoding(fixed))]
    pub retry_attempts: u32,
    #[bilrost(tag(4), encoding(fixed))]
    pub retry_count_since_last_stored_command: u32,
}

impl EntryMetadata {
    /// The deployment the entry is pinned to, if any.
    #[inline]
    pub fn pinned_deployment(&self) -> Option<&str> {
        match &self.deployment {
            Some(EntryDeployment::Pinned(id)) => Some(id),
            Some(EntryDeployment::Affinity(_)) | None => None,
        }
    }

    /// The deployment the entry has an affinity to, if any, until it is pinned.
    #[inline]
    pub fn affinity_deployment(&self) -> Option<&str> {
        match &self.deployment {
            Some(EntryDeployment::Affinity(id)) => Some(id),
            Some(EntryDeployment::Pinned(_)) | None => None,
        }
    }

    pub fn for_invocation(
        pinned_deployment: Option<&PinnedDeployment>,
        deployment_affinity: Option<&DeploymentAffinity>,
    ) -> Self {
        Self {
            deployment: pinned_deployment
                .map(|pinned| EntryDeployment::Pinned(pinned.deployment_id.to_restring()))
                .or_else(|| {
                    deployment_affinity.map(|affinity| {
                        EntryDeployment::Affinity(affinity.deployment_id.to_restring())
                    })
                }),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use restate_clock::time::MillisSinceEpoch;

    #[test]
    fn entry_key_ordering_is_has_lock_then_run_at_then_seq() {
        use std::cmp::Ordering;

        let a = EntryKey::new(
            true,
            MillisSinceEpoch::new(1_744_000_000_000),
            1,
            EntryId::new(EntryKind::StateMutation, [99; 16]),
        );
        let b = EntryKey::new(
            true,
            MillisSinceEpoch::new(1_744_000_000_000),
            2,
            EntryId::new(EntryKind::Invocation, [1; 16]),
        );
        let c = EntryKey::new(
            true,
            MillisSinceEpoch::new(1_744_000_001_000),
            1,
            EntryId::new(EntryKind::Invocation, [1; 16]),
        );
        let d = EntryKey::new(
            false,
            MillisSinceEpoch::new(0),
            1,
            EntryId::new(EntryKind::Invocation, [1; 16]),
        );

        assert_eq!(a.cmp(&b), Ordering::Less, "seq should break ties");
        assert_eq!(b.cmp(&c), Ordering::Less, "run_at should sort before seq");
        assert_eq!(
            c.cmp(&d),
            Ordering::Less,
            "has_lock=true should sort before has_lock=false"
        );
    }

    #[test]
    fn scheduler_entry_value_decodes_from_stored_entry_value() {
        use std::num::NonZeroUsize;

        use bilrost::{Message, OwnedMessage};
        use restate_clock::UniqueTimestamp;

        let mut stats = EntryStatistics::new(
            UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_000_000_000))
                .unwrap(),
            RoughTimestamp::from(MillisSinceEpoch::new(1_744_000_000_000)),
        );
        stats.num_attempts = 3;
        stats.latest_attempt_wait_stats.blocked_on_lock_ms = 17;
        let stored = EntryValue {
            status: Status::BackingOff,
            metadata: EntryMetadata {
                deployment: Some(EntryDeployment::Affinity(
                    "dp_11nGQpCRmau6ypL82KH2TnP".into(),
                )),
                needed_memory: Some(NonZeroByteCount::new(NonZeroUsize::new(32_768).unwrap())),
                retry_attempts: 5,
                retry_count_since_last_stored_command: 2,
            },
            stats,
        };

        let decoded = SchedulerEntryValue::decode(stored.encode_to_bytes()).unwrap();

        assert_eq!(
            decoded,
            SchedulerEntryValue {
                status: Status::BackingOff,
                metadata: SchedulerEntryMetadata {
                    retry_attempts: 5,
                    retry_count_since_last_stored_command: 2,
                },
            }
        );
        assert_eq!(decoded, SchedulerEntryValue::from(&stored));
    }

    /// Pinned entries keep the encoding from before [`EntryDeployment`]: a string with tag 1.
    #[test]
    fn entry_deployment_encoding_is_compatible() {
        use bilrost::{BorrowedMessage, Message, OwnedMessage};

        #[derive(Debug, PartialEq, bilrost::Message)]
        struct OldMetadata {
            #[bilrost(tag(1))]
            deployment: Option<ReString>,
        }

        let id = ReString::from("dp_11nGQpCRmau6ypL82KH2TnP");
        let metadata = |deployment| EntryMetadata {
            deployment: Some(deployment),
            ..Default::default()
        };

        let old = OldMetadata {
            deployment: Some(id.clone()),
        };
        let pinned = metadata(EntryDeployment::Pinned(id.clone())).encode_to_vec();
        assert_eq!(pinned, old.encode_to_vec());
        assert_eq!(
            EntryMetadataRef::decode_borrowed(&pinned)
                .unwrap()
                .pinned_deployment(),
            Some(id.as_str())
        );

        // An older node reads an entry with an affinity as not pinned.
        let affinity = metadata(EntryDeployment::Affinity(id.clone())).encode_to_vec();
        assert_eq!(
            OldMetadata::decode(affinity.as_slice()).unwrap(),
            OldMetadata { deployment: None }
        );
        assert_eq!(
            EntryMetadataRef::decode_borrowed(&affinity)
                .unwrap()
                .deployment,
            Some(EntryDeploymentRef::Affinity(&id))
        );
    }
}
