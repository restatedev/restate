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
//! and `entry_by_created/1` also how it was invoked from its origin, both of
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
//! value: handler?, scope?, service_key?, invoked_by_service?, limit_key?
//! ```
//!
//! A page of the newest entries merges one run per service active in its hours;
//! a service's page reads one run per hour. The value holds every other field
//! of the entry that never changes ([`EntryByCreatedValue`]): its handler and
//! scope, and how it was invoked, its object's key or workflow's ID, its
//! caller's service and its limit key. A read can check or return them without
//! fetching the entry, and a read of the other indexes looks them up here, by
//! the entry's creation time, service and ID. Key and value never change after
//! the entry is created, so only creating, adopting and deleting an entry
//! writes the index; stage and status changes don't. It replaced
//! `entry_by_service_created/1`, a run per service and handler for all time,
//! which is retired: a store that maintained it drops it at open.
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
//! value: handler?, scope?          (entry_by_status_created/1: created_at is in the key)
//! value: handler?, scope?, created_at   (entry_by_status_transitioned/1)
//! ```
//!
//! With the creation time, which the first index's key holds and the
//! second's value, a read builds the entry's key in `entry_by_created/1`.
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

use std::borrow::Cow;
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
use restate_types::LimitKey;
use restate_types::vqueues::{CanonicalEntryId, EntryTargetRef};
use restate_util_string::ReString;

use crate::PartitionStoreTransaction;
use crate::index::{
    IndexValue, IndexValueOf, IndexValueRef, PrepareLaneSelection, SecondaryIndex,
    SecondaryIndexKey, TimeBucket,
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
    /// holds the entry's other fixed fields ([`EntryByCreatedValue`]).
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
    value: EntryByCreatedValue {
        handler: Option<&str>, // none: a state mutation
        scope: Option<&str>,
        service_key: Option<&str>, // none: a service
        invoked_by_service: Option<&str>, // none: not invoked by a service
        limit_key: Option<&str>,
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

/// What `entry_by_status_created/1` stores with each key: the parts of the
/// entry's target its key doesn't hold, its handler, none for a state mutation,
/// and its scope. Both are fixed when the entry is created.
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

impl<'a> IndexValueRef<'a> for EntryTargetValueRef<'a> {
    fn encoded_len(&self) -> usize {
        strings_len(&[self.handler, self.scope])
    }

    fn encode<B: BufMut>(&self, buffer: &mut B) {
        put_strings(&[self.handler, self.scope], 0, buffer);
    }

    fn decode(mut bytes: &'a [u8]) -> crate::Result<Self> {
        let [handler, scope] = take_strings(&mut bytes, 0)?;
        finish(bytes)?;
        Ok(Self { handler, scope })
    }
}

/// What `entry_by_created/1` stores with each key: every field of the entry
/// that never changes and that its key doesn't hold. Its handler and scope, as
/// [`EntryTargetValue`], and how its invocation was invoked: the virtual
/// object's key or the workflow's ID, the service of the invocation that invoked
/// it, and its limit key. A state mutation has a key, the object's, and none of
/// the others but the scope. All are fixed when the entry is created, so the
/// value is written once, with the key.
///
/// For example, `Edge/route` calling the exclusive handler `Cart/add` of
/// object `c-7` with limit key `tenant-a/eu`:
///
/// ```text
/// handler  scope  service_key  invoked_by_service  limit_key
/// "add"    -      "c-7"        "Edge"              "tenant-a/eu"
/// ```
pub enum EntryByCreatedValue {}

impl IndexValue for EntryByCreatedValue {
    type Ref<'a> = EntryByCreatedValueRef<'a>;
}

/// An [`EntryByCreatedValue`], borrowing its strings from the entry or the
/// stored bytes. Each field equals the `sys_invocation_status` column of its
/// invocation it is named after: `target_handler_name`, `scope`,
/// `target_service_key`, `invoked_by_service_name` and `limit_key`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryByCreatedValueRef<'a> {
    pub handler: Option<&'a str>,
    pub scope: Option<&'a str>,
    /// The virtual object's key or the workflow's ID; none for a service.
    pub service_key: Option<&'a str>,
    /// The service of the invocation that invoked it, if a service did.
    pub invoked_by_service: Option<&'a str>,
    /// Its limit key, as text (`l1` or `l1/l2`); none without one.
    pub limit_key: Option<&'a str>,
}

impl EntryByCreatedValueRef<'_> {
    fn fields(&self) -> [Option<&str>; 5] {
        [
            self.handler,
            self.scope,
            self.service_key,
            self.invoked_by_service,
            self.limit_key,
        ]
    }
}

impl<'a> IndexValueRef<'a> for EntryByCreatedValueRef<'a> {
    fn encoded_len(&self) -> usize {
        strings_len(&self.fields())
    }

    fn encode<B: BufMut>(&self, buffer: &mut B) {
        put_strings(&self.fields(), LAYOUT_MARKER, buffer);
    }

    fn decode(mut bytes: &'a [u8]) -> crate::Result<Self> {
        let [handler, scope, service_key, invoked_by_service, limit_key] =
            take_strings(&mut bytes, LAYOUT_MARKER)?;
        finish(bytes)?;
        Ok(Self {
            handler,
            scope,
            service_key,
            invoked_by_service,
            limit_key,
        })
    }
}

/// What `entry_by_status_transitioned/1` stores with each key: the entry's
/// handler and scope, as [`EntryTargetValue`], and when it was created. Its key
/// holds its service and ID; with the creation time, a read builds the entry's
/// key in `entry_by_created/1` and looks up the rest of its fixed fields
/// there with one point lookup.
pub enum EntryByStatusTransitionedValue {}

impl IndexValue for EntryByStatusTransitionedValue {
    type Ref<'a> = EntryByStatusTransitionedValueRef<'a>;
}

/// An [`EntryByStatusTransitionedValue`], borrowing its strings from the entry
/// or the stored bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryByStatusTransitionedValueRef<'a> {
    pub handler: Option<&'a str>,
    pub scope: Option<&'a str>,
    /// When the entry was created: its full timestamp.
    pub created_at: UniqueTimestamp,
}

impl<'a> IndexValueRef<'a> for EntryByStatusTransitionedValueRef<'a> {
    fn encoded_len(&self) -> usize {
        strings_len(&[self.handler, self.scope]) + encoded_len_varint(self.created_at.as_u64())
    }

    fn encode<B: BufMut>(&self, buffer: &mut B) {
        put_strings(&[self.handler, self.scope], LAYOUT_MARKER, buffer);
        encode_varint(self.created_at.as_u64(), buffer);
    }

    fn decode(mut bytes: &'a [u8]) -> crate::Result<Self> {
        let [handler, scope] = take_strings(&mut bytes, LAYOUT_MARKER)?;
        let created_at = decode_varint(&mut bytes).map_err(|_| StorageError::DataIntegrityError)?;
        let created_at =
            UniqueTimestamp::try_from(created_at).map_err(|_| StorageError::DataIntegrityError)?;
        finish(bytes)?;
        Ok(Self {
            handler,
            scope,
            created_at,
        })
    }
}

// The values encode their optional strings the same way: a byte of flags, bit
// `i` set if field `i` is present, followed by each present field's length (a
// varint) and UTF-8 bytes, in field order. So the handler is bit 0 and the scope
// bit 1 in every value. A value may follow them with fields of its own
// (`EntryByStatusTransitionedValueRef`'s creation time). Decoding is strict: a
// flag of a field the value doesn't have, or bytes left over, is corrupt data.

/// The flags' top bit, which every value of `entry_by_created/1` and
/// `entry_by_status_transitioned/1` sets and a read requires. Development
/// builds of v1.8.2, before its release, wrote both definitions with fewer
/// fields: the creation index only a handler and a scope, the transition index
/// no creation time. Their values lack the bit, so they fail to decode as
/// corrupt data instead of reading as entries without an origin. A released
/// definition changes its name instead (README rule 1).
const LAYOUT_MARKER: u8 = 1 << 7;

fn strings_len(fields: &[Option<&str>]) -> usize {
    1 + fields
        .iter()
        .flatten()
        .map(|value| encoded_len_varint(value.len() as u64) + value.len())
        .sum::<usize>()
}

/// Writes `fields` with `marker`, [`LAYOUT_MARKER`] or 0, set in the flags.
fn put_strings<B: BufMut>(fields: &[Option<&str>], marker: u8, buffer: &mut B) {
    debug_assert!(fields.len() < 8);
    let flags = fields
        .iter()
        .enumerate()
        .filter(|(_, value)| value.is_some())
        .fold(marker, |flags, (bit, _)| flags | 1 << bit);
    buffer.put_u8(flags);
    for value in fields.iter().flatten() {
        encode_varint(value.len() as u64, buffer);
        buffer.put_slice(value.as_bytes());
    }
}

/// Reads `N` fields whose flags have `marker`, [`LAYOUT_MARKER`] or 0, set.
fn take_strings<'a, const N: usize>(
    bytes: &mut &'a [u8],
    marker: u8,
) -> crate::Result<[Option<&'a str>; N]> {
    const { assert!(N < 8) };
    let (&flags, rest) = bytes
        .split_first()
        .ok_or(StorageError::DataIntegrityError)?;
    *bytes = rest;
    if flags & marker != marker {
        return Err(StorageError::DataIntegrityError);
    }
    let flags = flags & !marker;
    if u16::from(flags) >> N != 0 {
        return Err(StorageError::DataIntegrityError);
    }
    let mut fields = [None; N];
    for (bit, field) in fields.iter_mut().enumerate() {
        if flags & (1 << bit) == 0 {
            continue;
        }
        let len = decode_varint(bytes).map_err(|_| StorageError::DataIntegrityError)?;
        let len = usize::try_from(len).map_err(|_| StorageError::DataIntegrityError)?;
        if bytes.remaining() < len {
            return Err(StorageError::DataIntegrityError);
        }
        let (value, tail) = bytes.split_at(len);
        *bytes = tail;
        *field = Some(std::str::from_utf8(value).map_err(|_| StorageError::DataIntegrityError)?);
    }
    Ok(fields)
}

/// Fails unless a value's bytes are all read.
fn finish(bytes: &[u8]) -> crate::Result<()> {
    if bytes.is_empty() {
        Ok(())
    } else {
        Err(StorageError::DataIntegrityError)
    }
}

/// The text of a limit key, as `sys_invocation_status.limit_key` shows it:
/// `l1` or `l1/l2`, none without one.
pub(crate) fn limit_key_text(key: &LimitKey<ReString>) -> Option<Cow<'_, str>> {
    match key {
        LimitKey::None => None,
        LimitKey::L1(l1) => Some(Cow::Borrowed(l1.as_str())),
        LimitKey::L2(..) => Some(Cow::Owned(key.to_string())),
    }
    .filter(|text| !text.is_empty())
}

/// The key of the virtual object or the workflow `target` names, as
/// `sys_invocation_status.target_service_key` shows it; a state mutation's is
/// its object's. None for a service.
pub(crate) fn service_key<'a>(target: &EntryTargetRef<'a>) -> Option<&'a str> {
    match *target {
        EntryTargetRef::Service { .. } => None,
        EntryTargetRef::VirtualObject { key, .. } | EntryTargetRef::Workflow { key, .. } => {
            Some(key)
        }
    }
}

/// Removes the key of `before` and adds the key of `after`, each with the
/// entry's fixed fields ([`EntryByCreatedValue`]). Key and value are fixed when
/// the entry is created, so an update writes nothing, unless it adds the entry
/// to an index still being built.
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
        let limit_key = new.and_then(|_| limit_key_text(context.origin.limit_key));
        let value = EntryByCreatedValueRef {
            handler: context.target.handler(),
            scope: context.target.scope(),
            service_key: service_key(context.target),
            invoked_by_service: context.origin.invoked_by_service,
            limit_key: limit_key.as_deref(),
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
    /// service, newest transitioned first; each key holds the entry's handler,
    /// scope and creation time ([`EntryByStatusTransitionedValue`]).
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
    value: EntryByStatusTransitionedValue {
        handler: Option<&str>,
        scope: Option<&str>,
        created_at: UniqueTimestamp,
    },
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
        (before, after),
        StatusLayout {
            time: |stats| stats.created_at,
            key: |(stage, status, created_at, canonical_id)| {
                EntryByStatusCreatedKey::borrowed(
                    stage,
                    status,
                    Reverse(hour_bucket(created_at)),
                    context.target.service(),
                    Reverse(created_at),
                    canonical_id,
                )
            },
            value: |_: &EntryStatistics| EntryTargetValueRef {
                handler: context.target.handler(),
                scope: context.target.scope(),
            },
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
        (before, after),
        StatusLayout {
            time: |stats| stats.transitioned_at,
            key: |(stage, status, transitioned_at, canonical_id)| {
                EntryByStatusTransitionedKey::borrowed(
                    stage,
                    status,
                    Reverse(hour_bucket(transitioned_at)),
                    context.target.service(),
                    Reverse(transitioned_at),
                    canonical_id,
                )
            },
            value: |stats: &EntryStatistics| EntryByStatusTransitionedValueRef {
                handler: context.target.handler(),
                scope: context.target.scope(),
                created_at: stats.created_at,
            },
        },
    );
}

/// How one of the two status indexes lays out an entry ([`apply_by_status`]).
struct StatusLayout<KeyOf, ValueOf> {
    /// The timestamp that orders the index.
    time: fn(&EntryStatistics) -> UniqueTimestamp,
    /// The key, from the stage, status, that time and the entry's ID: a change
    /// of any of them moves the key.
    key: KeyOf,
    /// The value, from the entry's statistics.
    value: ValueOf,
}

/// Removes the key of `before` and adds the key of `after`, each only if its
/// entry's stage is known ([`status_indexes_hold`]), each laid out by `layout`.
fn apply_by_status<'v, K>(
    storage: &mut PartitionStoreTransaction<'_>,
    id: u32,
    context: &EntryContext<'_>,
    (before, after): (Option<&EntryStateRef<'_>>, Option<&EntryStateRef<'_>>),
    StatusLayout { time, key, value }: StatusLayout<
        impl Fn((Stage, Status, UniqueTimestamp, CanonicalEntryId)) -> K,
        impl Fn(&EntryStatistics) -> IndexValueOf<'v, K::Index>,
    >,
) where
    K: SecondaryIndexKey,
    K::Index: SecondaryIndex<Scope = IndexScope>,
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
        let (old_key, new_key) = (old.map(&key), new.map(&key));
        storage.update_secondary_index_entry_with_id(
            id,
            old_key
                .as_ref()
                .zip(before)
                .map(|(key, entry)| (key, value(entry.stats))),
            new_key
                .as_ref()
                .zip(after)
                .map(|(key, entry)| (key, value(entry.stats))),
        );
    }
}

#[cfg(test)]
mod tests;
