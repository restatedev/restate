// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The entry indexes: secondary indexes over VQueue entries, released together
//! and switched on by `experimental-enable-indexes`.
//!
//! Each index takes the entry's service, handler and scope from its target,
//! which every write passes (`EntryContext`), so the entry header stays as it
//! is.
//!
//! **Entries by creation hour and service, newest created first**
//! (`entry_by_created/1`) holds one key for every entry, of both kinds, in
//! every stage, including finished entries kept for their retention. It leads
//! with the start of the hour in which the entry was created, so that the
//! newest entries of all services are the first keys:
//!
//! ```text
//! xI | partition | index ID | hour ↓ | service | created_at ↓ | canonical entry ID
//!                             h9       "Other"   t9             inv_…
//!                             h9       "Utils"   t8             inv_…
//!                             h8       "Utils"   t7             inv_…
//! value: handler?, scope?
//! ```
//!
//! A page of the newest entries merges one run per service active in its hours;
//! a service's page reads one run per hour. The value holds the entry's handler
//! and scope, which a read can check or return without fetching the entry. Key
//! and value never change after the entry is created, so only creating,
//! adopting and deleting an entry writes the index; stage and status changes
//! don't. It replaced `entry_by_service_created/1`, a run per service and
//! handler for all time, which is retired: a store that maintained it drops it
//! at open.
//!
//! **Entries by stage and status, newest created first**
//! (`entry_by_status_created/1`) and **newest transitioned first**
//! (`entry_by_status_transitioned/1`) hold one key for every entry in a known
//! stage, of both kinds, and lead with its stored stage and status. Below that,
//! they are laid out like `entry_by_created/1`, by the creation time in the
//! first and by the stored `transitioned_at`, when the entry entered its stage,
//! in the second:
//!
//! ```text
//! xI | partition | index ID | stage | status | hour ↓ | service | time ↓ | canonical entry ID
//!                             finished killed    h9       "Utils"   t9       inv_…
//!                             finished succeeded h9       "Other"   t9       inv_…
//!                             finished succeeded h9       "Utils"   t8       inv_…
//!                             finished succeeded h8       "Utils"   t7       inv_…
//!                             running  started   h9       "Utils"   t9       inv_…
//! value: handler?, scope?
//! ```
//!
//! Each stage and status is one contiguous range over all hours and services.
//! Finished entries that succeeded, typically the bulk of a partition, are one
//! range that a page of any other outcome or stage never reads; a page of
//! killed entries in the past hours reads only the killed range's newest hours.
//! The key moves whenever the entry's stage or status changes, and, in the
//! second index, when its `transitioned_at` does. An entry in a stage this
//! binary doesn't know has no key.
//!
//! The status indexes replaced `active_entry_by_stage/1`, a run per active
//! stage, service and handler, and `finished_entry_by_outcome/1`, a run per
//! outcome, service and handler of Finished entries: their pages read the
//! status indexes' lanes in the same order. Both are retired: a store that
//! maintained them drops them at open.
//!
//! Every index projects an entry's old and new state to its optional key and
//! writes only when the two differ.

use std::cmp::Reverse;
use std::ops::Bound;
use std::ops::RangeInclusive;

use bytes::{Buf, BufMut};
use prost::encoding::{decode_varint, encode_varint, encoded_len_varint};

use restate_clock::time::MillisSinceEpoch;
use restate_clock::{RoughTimestamp, UniqueTimestamp};
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{EntryContext, EntryStateRef, Stage, Status};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::tables::index::{
    EntryByCreated as InvocationsByCreation, EntryByStatusCreated as InvocationsByStatus,
    EntryByStatusTransitioned as InvocationsByStatusTransitioned,
    EntryStatusByCreated as EntriesByCreated, EntryStatusByStatusCreated as EntriesByStatusCreated,
    EntryStatusByStatusTransitioned as EntriesByStatusTransitioned,
};
use restate_types::vqueues::CanonicalEntryId;

use crate::PartitionStoreTransaction;
use crate::index::{
    IndexValue, IndexValueRef, PrepareLaneSelection, SecondaryIndex, SecondaryIndexKey, TimeBucket,
};
use crate::keys::codecs::{
    CanonicalEntryIdCodec, ReverseRoughTimestampCodec, ReverseUniqueTimestampCodec,
    ServiceNameCodec, StageRankCodec, StatusCodec,
};
use crate::keys::header::IndexScope;
use crate::keys::selection::KeySelection;
use crate::keys::selection::codec::hour_bucket_range;
use crate::registry::Family;

/// The entry indexes, released together.
pub(crate) const ENTRY_INDEXES: Family = Family {
    definitions: &[
        &ENTRY_BY_CREATED,
        &ENTRY_BY_STATUS_CREATED,
        &ENTRY_BY_STATUS_TRANSITIONED,
    ],
    requires_vqueues: true,
};

crate::index::macros::define_secondary_index!(
    /// Entries by creation hour and service, newest created first; each key
    /// holds the entry's handler and scope ([`EntryTargetValue`]).
    ///
    /// Since v1.8.2
    EntryByCreated,
    definition: "entry_by_created/1",
    introduced: (1, 8, 2),
    family: ENTRY_INDEXES, apply: apply_entry_by_created,
    // The key, in byte order after `xI | partition | index ID`:
    key: EntryByCreatedKey {
        bucket created_hour:        desc ReverseRoughTimestampCodec = hour(created_at),
        run    target_service_name: asc  ServiceNameCodec => str,
               created_at:          desc ReverseUniqueTimestampCodec,
        ref    canonical_id:             CanonicalEntryIdCodec,
    },
    // Fixed when the entry is created; encoded below.
    value: EntryTargetValue {
        handler: Option<&str>, // none: a state mutation
        scope: Option<&str>,
    },
    // What a read returns after merging each hour's runs: not the key order.
    delivers: created_at desc,
    serves: [InvocationsByCreation, EntriesByCreated],
);

/// The hour of a time: the bucket that orders `entry_by_created/1` and the two
/// status indexes, as a write stores it ([`hour_bucket`]) and as a read takes it
/// for an interval of times, the hours of its ends.
pub const HOUR: TimeBucket = TimeBucket {
    write: hour_bucket,
    read: hours_between,
};

/// The hours, oldest to newest, that may hold a time in an interval.
fn hours_between(
    lower: Bound<&MillisSinceEpoch>,
    upper: Bound<&MillisSinceEpoch>,
) -> Option<RangeInclusive<RoughTimestamp>> {
    hour_bucket_range(lower, upper).map(|(Reverse(newest), Reverse(oldest))| oldest..=newest)
}

/// The start of the hour in which `at` falls: the bucket that orders the keys of
/// `entry_by_created/1` and the two status indexes, newest first.
pub fn hour_bucket(at: UniqueTimestamp) -> RoughTimestamp {
    RoughTimestamp::from_unix_millis_clamped(at.to_unix_millis()).floor_to_hour()
}

/// What `entry_by_created/1` and the two status indexes store with each key: the
/// parts of the entry's target their keys don't hold, its handler, none for a
/// state mutation, and its scope. Both are fixed when the entry is created.
pub enum EntryTargetValue {}

impl IndexValue for EntryTargetValue {
    type Ref<'a> = EntryTargetValueRef<'a>;
}

/// An [`EntryTargetValue`], borrowing its strings from the entry or the stored
/// bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryTargetValueRef<'a> {
    pub handler: Option<&'a str>,
    pub scope: Option<&'a str>,
}

// Encoded as a byte of flags, which fields are present, followed by each present
// field's length (a varint) and UTF-8 bytes, handler first.
const HAS_HANDLER: u8 = 0b01;
const HAS_SCOPE: u8 = 0b10;

impl<'a> IndexValueRef<'a> for EntryTargetValueRef<'a> {
    fn encoded_len(&self) -> usize {
        let field = |value: Option<&str>| {
            value.map_or(0, |value| {
                encoded_len_varint(value.len() as u64) + value.len()
            })
        };
        1 + field(self.handler) + field(self.scope)
    }

    fn encode<B: BufMut>(&self, buffer: &mut B) {
        let mut flags = 0;
        if self.handler.is_some() {
            flags |= HAS_HANDLER;
        }
        if self.scope.is_some() {
            flags |= HAS_SCOPE;
        }
        buffer.put_u8(flags);
        for value in [self.handler, self.scope].into_iter().flatten() {
            encode_varint(value.len() as u64, buffer);
            buffer.put_slice(value.as_bytes());
        }
    }

    fn decode(bytes: &'a [u8]) -> crate::Result<Self> {
        let (&flags, mut rest) = bytes
            .split_first()
            .ok_or(StorageError::DataIntegrityError)?;
        if flags & !(HAS_HANDLER | HAS_SCOPE) != 0 {
            return Err(StorageError::DataIntegrityError);
        }
        let mut field = |present: bool| -> crate::Result<Option<&'a str>> {
            if !present {
                return Ok(None);
            }
            let len = decode_varint(&mut rest).map_err(|_| StorageError::DataIntegrityError)?;
            let len = usize::try_from(len).map_err(|_| StorageError::DataIntegrityError)?;
            if rest.remaining() < len {
                return Err(StorageError::DataIntegrityError);
            }
            let (value, tail) = rest.split_at(len);
            rest = tail;
            std::str::from_utf8(value)
                .map(Some)
                .map_err(|_| StorageError::DataIntegrityError)
        };
        let handler = field(flags & HAS_HANDLER != 0)?;
        let scope = field(flags & HAS_SCOPE != 0)?;
        if !rest.is_empty() {
            return Err(StorageError::DataIntegrityError);
        }
        Ok(Self { handler, scope })
    }
}

/// Removes the key of `before` and adds the key of `after`, each with the
/// entry's handler and scope. Key and value are fixed when the entry is
/// created, so an update writes nothing.
fn apply_entry_by_created(
    storage: &mut PartitionStoreTransaction<'_>,
    id: u32,
    context: &EntryContext<'_>,
    before: Option<&EntryStateRef<'_>>,
    after: Option<&EntryStateRef<'_>>,
) {
    let project = |entry: &EntryStateRef<'_>| {
        (
            entry.stats.created_at,
            entry
                .entry_key
                .to_canonical_entry_id(context.qid.partition_key()),
        )
    };
    let (old, new) = (before.map(project), after.map(project));
    if old != new {
        let value = EntryTargetValueRef {
            handler: context.target.handler(),
            scope: context.target.scope(),
        };
        let key = |(created_at, canonical_id)| {
            EntryByCreatedKey::borrowed(
                Reverse(hour_bucket(created_at)),
                context.target.service(),
                Reverse(created_at),
                canonical_id,
            )
        };
        let (old, new) = (old.map(key), new.map(key));
        storage.update_secondary_index_entry_with_id(
            id,
            old.as_ref().map(|key| (key, value)),
            new.as_ref().map(|key| (key, value)),
        );
    }
}

crate::index::macros::define_secondary_index!(
    /// Entries in a known stage by stored stage and status, creation hour and
    /// service, newest created first; each key holds the entry's handler and
    /// scope ([`EntryTargetValue`]).
    ///
    /// Since v1.8.2
    EntryByStatusCreated,
    definition: "entry_by_status_created/1",
    introduced: (1, 8, 2),
    family: ENTRY_INDEXES, apply: apply_entry_by_status_created,
    // The key, in byte order after `xI | partition | index ID`:
    key: EntryByStatusCreatedKey {
        lane   stage:               asc  StageRankCodec,
        lane   status:              asc  StatusCodec,
        bucket created_hour:        desc ReverseRoughTimestampCodec = hour(created_at),
        run    target_service_name: asc  ServiceNameCodec => str,
               created_at:          desc ReverseUniqueTimestampCodec,
        ref    canonical_id:             CanonicalEntryIdCodec,
    },
    value: EntryTargetValue { handler: Option<&str>, scope: Option<&str> },
    // Every stage this binary knows with every status (`status_indexes_hold`).
    lanes: KEYED_LANES,
    // What a read returns after merging the lanes, and each one's runs.
    delivers: created_at desc,
    serves: [InvocationsByStatus, EntriesByStatusCreated],
);

crate::index::macros::define_secondary_index!(
    /// Entries in a known stage by stored stage and status, transition hour and
    /// service, newest transitioned first; each key holds the entry's handler
    /// and scope ([`EntryTargetValue`]).
    ///
    /// Since v1.8.2
    EntryByStatusTransitioned,
    definition: "entry_by_status_transitioned/1",
    introduced: (1, 8, 2),
    family: ENTRY_INDEXES, apply: apply_entry_by_status_transitioned,
    // The key, in byte order after `xI | partition | index ID`:
    key: EntryByStatusTransitionedKey {
        lane   stage:               asc  StageRankCodec,
        lane   status:              asc  StatusCodec,
        bucket transitioned_hour:   desc ReverseRoughTimestampCodec = hour(transitioned_at),
        run    target_service_name: asc  ServiceNameCodec => str,
               transitioned_at:     desc ReverseUniqueTimestampCodec,
        ref    canonical_id:             CanonicalEntryIdCodec,
    },
    value: EntryTargetValue { handler: Option<&str>, scope: Option<&str> },
    // Every stage this binary knows with every status (`status_indexes_hold`).
    lanes: KEYED_LANES,
    // What a read returns after merging the lanes, and each one's runs.
    delivers: transitioned_at desc,
    serves: [InvocationsByStatusTransitioned, EntriesByStatusTransitioned],
);

/// Whether the two status indexes hold an entry in `stage`: every stage this
/// binary knows. A new stage needs a rank in [`StageRankCodec`], a decision
/// here, and new definition names, since it changes both indexes' membership
/// (README rule 1): a binary that doesn't know the stage projects no key for
/// it, and would leave a newer binary's key behind. The same holds for a new
/// [`StatusCodec`] rank.
///
/// A new stage also ships only behind a version barrier with a feature change,
/// which raises the store's minimum version: no binary reads an entry in a stage
/// it doesn't know. So queries treat both indexes as holding every entry, with
/// or without a condition on the stage.
pub fn status_indexes_hold(stage: Stage) -> bool {
    match stage {
        Stage::Inbox | Stage::Running | Stage::Suspended | Stage::Paused | Stage::Finished => true,
        Stage::Unknown => false,
    }
}

/// The stages in the order the two status indexes key them
/// ([`StageRankCodec`]): every stage they hold.
const KEYED_STAGES: [Stage; 5] = [
    Stage::Finished,
    Stage::Inbox,
    Stage::Paused,
    Stage::Running,
    Stage::Suspended,
];

/// Every stored status, in the order the two status indexes key them
/// ([`StatusCodec`]).
const KEYED_STATUSES: [Status; 10] = [
    Status::BackingOff,
    Status::Cancelled,
    Status::Failed,
    Status::Killed,
    Status::New,
    Status::Scheduled,
    Status::Started,
    Status::Succeeded,
    Status::Unknown,
    Status::Yielded,
];

/// The lanes of the two status indexes, in key order: every one of
/// [`KEYED_STAGES`] with every one of [`KEYED_STATUSES`].
const KEYED_LANES: [(Stage, Status); KEYED_STAGES.len() * KEYED_STATUSES.len()] = {
    let mut lanes = [(Stage::Unknown, Status::Unknown); KEYED_STAGES.len() * KEYED_STATUSES.len()];
    let mut at = 0;
    while at < lanes.len() {
        lanes[at] = (
            KEYED_STAGES[at / KEYED_STATUSES.len()],
            KEYED_STATUSES[at % KEYED_STATUSES.len()],
        );
        at += 1;
    }
    lanes
};

/// The bit of `status` in a set of [`KEYED_STATUSES`]: its position.
#[cfg(test)]
const fn status_bit(status: Status) -> u16 {
    let mut at = 0;
    while at < KEYED_STATUSES.len() {
        if KEYED_STATUSES[at] as u8 == status as u8 {
            return 1 << at;
        }
        at += 1;
    }
    0
}

// Each view's lanes, by the lane rule of its `lanes {}` images
// (`restate_storage_query_api::schema::index::LaneView`): the stages and stored
// statuses whose keys can hold a row of a query, in key order, and the
// selection of a lane's keys.
impl EntryByStatusCreatedKey {
    /// The lanes of an invocation query of `alternatives`, from each one's
    /// conditions on `stage`, `effective_status`, `completed` and the
    /// deprecated `status` and `completion_result`, which hold together. An
    /// invocation shows its entry's stage and effective status, so conditions
    /// on them keep exactly the pairs [`Self::entry_lanes`] keeps for an entry;
    /// `completed` keeps Finished's. A pair no code path writes makes the
    /// `unknown` sentinel, and its invocation shows its stored status and
    /// result: completed with either result in Finished, any other status
    /// without a result elsewhere.
    pub fn lanes(
        alternatives: &[Selection<InvocationsByStatus>],
    ) -> impl Iterator<Item = (Stage, Status)> {
        Self::candidate_lanes(alternatives)
    }

    /// The lanes of an entry query of `alternatives`, from each one's
    /// conditions on the stage and the effective status.
    pub fn entry_lanes(
        alternatives: &[Selection<EntriesByStatusCreated>],
    ) -> impl Iterator<Item = (Stage, Status)> {
        Self::candidate_lanes(alternatives)
    }

    /// The keys an invocation query may match in the lanes of every one of
    /// `stages` with every one of `statuses`.
    pub fn prepare_lanes(
        selection: &Selection<InvocationsByStatus>,
        stages: &[Stage],
        statuses: &[Status],
    ) -> crate::Result<KeySelection<Self>> {
        Self::prepare_lane_candidates(selection, stages, statuses)
    }

    /// The keys an entry query may match in the lanes of every one of `stages`
    /// with every one of `statuses`.
    pub fn prepare_entry_lanes(
        selection: &Selection<EntriesByStatusCreated>,
        stages: &[Stage],
        statuses: &[Status],
    ) -> crate::Result<KeySelection<Self>> {
        Self::prepare_lane_candidates(selection, stages, statuses)
    }
}

impl EntryByStatusTransitionedKey {
    /// The lanes of an invocation query of `alternatives`, as
    /// [`EntryByStatusCreatedKey::lanes`].
    pub fn lanes(
        alternatives: &[Selection<InvocationsByStatusTransitioned>],
    ) -> impl Iterator<Item = (Stage, Status)> {
        Self::candidate_lanes(alternatives)
    }

    /// The keys an invocation query may match in the lanes of every one of
    /// `stages` with every one of `statuses`.
    pub fn prepare_lanes(
        selection: &Selection<InvocationsByStatusTransitioned>,
        stages: &[Stage],
        statuses: &[Status],
    ) -> crate::Result<KeySelection<Self>> {
        Self::prepare_lane_candidates(selection, stages, statuses)
    }

    /// The lanes of an entry query of `alternatives`, as
    /// [`EntryByStatusCreatedKey::entry_lanes`].
    pub fn entry_lanes(
        alternatives: &[Selection<EntriesByStatusTransitioned>],
    ) -> impl Iterator<Item = (Stage, Status)> {
        Self::candidate_lanes(alternatives)
    }

    /// The keys an entry query may match in the lanes of every one of `stages`
    /// with every one of `statuses`.
    pub fn prepare_entry_lanes(
        selection: &Selection<EntriesByStatusTransitioned>,
        stages: &[Stage],
        statuses: &[Status],
    ) -> crate::Result<KeySelection<Self>> {
        Self::prepare_lane_candidates(selection, stages, statuses)
    }
}

/// Removes the key of `before` and adds the key of `after` in
/// `entry_by_status_created/1`.
fn apply_entry_by_status_created(
    storage: &mut PartitionStoreTransaction<'_>,
    id: u32,
    context: &EntryContext<'_>,
    before: Option<&EntryStateRef<'_>>,
    after: Option<&EntryStateRef<'_>>,
) {
    apply_by_status(
        storage,
        id,
        context,
        before,
        after,
        |stats| stats.created_at,
        |(stage, status, created_at, canonical_id)| {
            EntryByStatusCreatedKey::borrowed(
                stage,
                status,
                Reverse(hour_bucket(created_at)),
                context.target.service(),
                Reverse(created_at),
                canonical_id,
            )
        },
    );
}

/// Removes the key of `before` and adds the key of `after` in
/// `entry_by_status_transitioned/1`.
fn apply_entry_by_status_transitioned(
    storage: &mut PartitionStoreTransaction<'_>,
    id: u32,
    context: &EntryContext<'_>,
    before: Option<&EntryStateRef<'_>>,
    after: Option<&EntryStateRef<'_>>,
) {
    apply_by_status(
        storage,
        id,
        context,
        before,
        after,
        |stats| stats.transitioned_at,
        |(stage, status, transitioned_at, canonical_id)| {
            EntryByStatusTransitionedKey::borrowed(
                stage,
                status,
                Reverse(hour_bucket(transitioned_at)),
                context.target.service(),
                Reverse(transitioned_at),
                canonical_id,
            )
        },
    );
}

/// Removes the key of `before` and adds the key of `after`, each only if its
/// entry's stage is known ([`status_indexes_hold`]), with the
/// entry's handler and scope. `time` picks the timestamp that orders the index,
/// and `key` lays the key out from the stage, status, that time and the entry's
/// ID: a change of any of them moves the key.
fn apply_by_status<K>(
    storage: &mut PartitionStoreTransaction<'_>,
    id: u32,
    context: &EntryContext<'_>,
    before: Option<&EntryStateRef<'_>>,
    after: Option<&EntryStateRef<'_>>,
    time: fn(&EntryStatistics) -> UniqueTimestamp,
    key: impl Fn((Stage, Status, UniqueTimestamp, CanonicalEntryId)) -> K,
) where
    K: SecondaryIndexKey,
    K::Index: SecondaryIndex<Scope = IndexScope, Value = EntryTargetValue>,
{
    let project = |entry: &EntryStateRef<'_>| {
        status_indexes_hold(entry.stage).then(|| {
            (
                entry.stage,
                entry.status,
                time(entry.stats),
                entry
                    .entry_key
                    .to_canonical_entry_id(context.qid.partition_key()),
            )
        })
    };
    let (old, new) = (before.and_then(project), after.and_then(project));
    if old != new {
        let value = EntryTargetValueRef {
            handler: context.target.handler(),
            scope: context.target.scope(),
        };
        let (old, new) = (old.map(&key), new.map(&key));
        storage.update_secondary_index_entry_with_id(
            id,
            old.as_ref().map(|key| (key, value)),
            new.as_ref().map(|key| (key, value)),
        );
    }
}

#[cfg(test)]
mod tests;
