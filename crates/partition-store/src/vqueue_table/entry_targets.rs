// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The target of a vqueue entry as queries show it ([`EntryTarget`]): the
//! service it targets, its handler and its scope, and how its invocation was
//! invoked, its **origin**: the virtual object's key or the workflow's ID, the
//! service of the invocation that invoked it, and its limit key. Each equals
//! the `sys_invocation_status` column of the same invocation it is named after.
//!
//! An entry's own record holds none of them: its metadata holds its pinned
//! deployment, memory and retries. So every read that shows them asks
//! [`EntryTargets::resolve`], which takes each from the first of these that
//! holds it:
//!
//! 1. **The entry indexes.** A read through an entry index takes what its key
//!    and value hold: every key holds the service, every value the handler and
//!    the scope, and `entry_by_created/1`'s value the origin too
//!    ([`EntryByCreatedValue`](super::EntryByCreatedValue)). A read that needs
//!    what its own index doesn't hold, or that goes through no index, looks it
//!    up in `entry_by_created/1`, where that index is Complete on the snapshot,
//!    with one point lookup: its key is the entry's creation time, service and
//!    ID. A status index's key or value holds the creation time; another read
//!    takes it from the entry's status, and the service from step 3.
//! 2. **The entry's own record**, which holds no target today. Once it stores
//!    the service and the scope, this step takes them from it, and step 3 goes.
//! 3. **The queue's metadata**, for the service and the scope. A stand-in for
//!    step 2, exact only because a queue's ID hashes its service and scope.
//! 4. **The invocation's status**, for an invocation's handler and origin, where
//!    `entry_by_created/1` isn't Complete. A state mutation has no handler, no
//!    caller and no limit key; its key is its object's, which names the lock
//!    its queue links to: every state mutation's queue is the object's
//!    exclusive queue, and links to the object's lock.
//!
//! ```text
//! read through entry_by_created/1 ──▶ 1. key: service; value: everything else
//! read through a status index ──────▶ 1. key: service; value: handler, scope;
//!                                        entry_by_created/1: origin
//! any other read ───────────────────▶ 2. the entry's record: nothing yet
//!                                     3. the queue's metadata: service, scope
//!                                     1. entry_by_created/1: handler, origin
//! where entry_by_created/1 isn't Complete ─▶ 4. the invocation's status, or
//!                                              the state mutation's queue
//! ```
//!
//! A read resolves only the fields it shows or filters on ([`TargetFields`]):
//! on reads that don't go through an entry index, the handler and the origin
//! cost a lookup per entry, so a read that shows only the service and the scope
//! stops at the queue, and one that shows no origin never looks it up.
//! Entries of a queue repeat, so a read keeps the queues it looked up, and a
//! read that fetches statuses in windows looks up a window's at once.

use std::cmp::Reverse;
use std::collections::HashMap;

use bilrost::BorrowedMessage;

use restate_clock::UniqueTimestamp;
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::RawStatusHeaderRef;
use restate_storage_api::vqueue_table::metadata::{VQueueLinkRef, VQueueMetaRef};
use restate_types::ServiceName;
use restate_types::identifiers::BaseEntryId;
use restate_types::vqueues::{CanonicalEntryId, EntryKind, VQueueId, VQueueIdRef};
use restate_util_string::ReString;

use crate::index::{IndexValueRef, SecondaryIndex, SecondaryIndexKey};
use crate::invocation_status_table::{InvocationStatusKeys, decode_invocation_status_lazy};
use crate::keys::header::IndexScope;
use crate::keys::{EncodeTableKey, KeyKind};
use crate::stats::aggregated::backfill::{invoked_by_service, limit_key};
use crate::table::MultiGetTable;
use crate::{ReadSnapshot, Result};

use super::EntryStatusKey;
use super::entry_index::{
    EntryByCreated, EntryByCreatedKey, EntryByCreatedValueRef, EntryByStatusTransitionedValueRef,
    EntryTargetValueRef, hour_bucket,
};
use super::metadata::MetaKey;

/// An entry's target and origin as queries show them ([`EntryTargets`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryTarget {
    /// The service: an invocation's, or the virtual object's whose state a
    /// state mutation changes.
    pub service: Option<ReString>,
    /// An invocation's handler; none for a state mutation.
    pub handler: Option<ReString>,
    /// The target's scope; none when unscoped.
    pub scope: Option<ReString>,
    /// The virtual object's key or the workflow's ID, a state mutation's
    /// object's key; none for a service.
    pub service_key: Option<ReString>,
    /// The service of the invocation that invoked an invocation, if a service
    /// did; none for a state mutation.
    pub invoked_by_service: Option<ReString>,
    /// An invocation's limit key, as text; none without one, and for a state
    /// mutation.
    pub limit_key: Option<ReString>,
}

impl EntryTarget {
    fn set_origin(&mut self, found: Found) {
        self.service_key = found.service_key;
        self.invoked_by_service = found.invoked_by_service;
        self.limit_key = found.limit_key;
    }
}

/// Which fields of the entries' targets a read resolves: only those it shows
/// or filters on, each level costing more than the one before.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum TargetFields {
    /// None: the read resolves no target.
    #[default]
    None,
    /// The service and the scope, which every entry index holds, and the
    /// queue's metadata otherwise: a lookup per queue, not per entry, batched
    /// per window when a read meets more queues than it keeps.
    Queue,
    /// Those, and the handler, which every entry index holds too, and a read
    /// of an invocation through none looks up.
    Handler,
    /// Those, and the origin: the service key, the caller's service and the
    /// limit key, which only `entry_by_created/1` holds, and any other read
    /// looks up.
    WithOrigin,
}

impl TargetFields {
    /// Whether the read resolves any field.
    pub fn any(self) -> bool {
        self != Self::None
    }

    /// The fields a read showing or filtering on `columns` resolves: the
    /// columns of [`EntryTarget`], named as in `sys_invocation_status`.
    pub fn of<'a>(columns: impl IntoIterator<Item = &'a str>) -> Self {
        columns
            .into_iter()
            .map(|column| match column {
                "target_service_key" | "invoked_by_service_name" | "limit_key" => Self::WithOrigin,
                "target_handler_name" => Self::Handler,
                "target_service_name" | "scope" => Self::Queue,
                _ => Self::None,
            })
            .max()
            .unwrap_or_default()
    }
}

/// What an entry index's key and value hold of an entry's target, as a read
/// through it found them ([`TargetSource::Index`]).
#[derive(Debug, Clone)]
pub struct IndexedTarget {
    /// Every field the read resolves through `entry_by_created/1`; the
    /// service, the handler and the scope through a status index.
    target: EntryTarget,
    /// Set if the read resolves an origin its index doesn't hold: the entry and
    /// when it was created, its key in `entry_by_created/1` with its service.
    lookup: Option<(CanonicalEntryId, UniqueTimestamp)>,
}

impl IndexedTarget {
    /// What `entry_by_created/1`'s key's `service` and `value` hold.
    pub(super) fn created(
        service: ServiceName,
        value: &[u8],
        fields: TargetFields,
    ) -> Result<Self> {
        let value = EntryByCreatedValueRef::decode(value)?;
        let mut target = EntryTarget {
            service: Some(service.into()),
            handler: value.handler.map(ReString::from),
            scope: value.scope.map(ReString::from),
            ..EntryTarget::default()
        };
        if fields == TargetFields::WithOrigin {
            target.set_origin(Found::origin_of(&value));
        }
        Ok(Self {
            target,
            lookup: None,
        })
    }

    /// What `entry_by_status_created/1`'s key's `service` and `value` hold, of
    /// entry `id` created at `created_at`, which its key holds too.
    pub(super) fn status_created(
        service: ServiceName,
        value: &[u8],
        id: CanonicalEntryId,
        created_at: UniqueTimestamp,
        fields: TargetFields,
    ) -> Result<Self> {
        let value = EntryTargetValueRef::decode(value)?;
        Ok(Self::of_status_index(
            service,
            value.handler,
            value.scope,
            (fields == TargetFields::WithOrigin).then_some((id, created_at)),
        ))
    }

    /// What `entry_by_status_transitioned/1`'s key's `service` and `value` hold,
    /// of entry `id`.
    pub(super) fn status_transitioned(
        service: ServiceName,
        value: &[u8],
        id: CanonicalEntryId,
        fields: TargetFields,
    ) -> Result<Self> {
        let value = EntryByStatusTransitionedValueRef::decode(value)?;
        Ok(Self::of_status_index(
            service,
            value.handler,
            value.scope,
            (fields == TargetFields::WithOrigin).then_some((id, value.created_at)),
        ))
    }

    fn of_status_index(
        service: ServiceName,
        handler: Option<&str>,
        scope: Option<&str>,
        lookup: Option<(CanonicalEntryId, UniqueTimestamp)>,
    ) -> Self {
        Self {
            target: EntryTarget {
                service: Some(service.into()),
                handler: handler.map(ReString::from),
                scope: scope.map(ReString::from),
                ..EntryTarget::default()
            },
            lookup,
        }
    }
}

/// What a read that goes through no entry index knows of an entry, for steps 1,
/// 3 and 4: its queue, its incarnation and when it was created.
#[derive(Debug, Clone)]
pub struct EntryRef<'a> {
    pub qid: VQueueIdRef<'a>,
    pub id: CanonicalEntryId,
    pub created_at: UniqueTimestamp,
}

impl<'a> EntryRef<'a> {
    /// The entry `id` whose status is `header`.
    pub fn of(id: &BaseEntryId, header: &RawStatusHeaderRef<'a>) -> Self {
        Self {
            qid: header.qid.clone(),
            id: id.canonicalize(header.seq),
            created_at: header.stats.created_at,
        }
    }
}

/// How a read found an entry.
pub enum TargetSource<'a> {
    /// Through an entry index, whose key and value hold its target.
    Index(&'a IndexedTarget),
    /// Another way.
    Entry(EntryRef<'a>),
}

/// The most queues a read keeps: past them, it forgets them and starts over.
const QUEUES: usize = 1024;

/// Resolves the targets of one read's entries on its snapshot, in the order of
/// the module docs, keeping what it looked up for the entries that follow.
pub struct EntryTargets {
    snapshot: ReadSnapshot,
    fields: TargetFields,
    /// `entry_by_created/1`, where it is Complete on the snapshot; `None` until
    /// first asked.
    created_index: Option<Option<IndexScope>>,
    /// Each queue's service and scope, as its metadata holds them.
    queues: HashMap<VQueueId, QueueTarget>,
    /// What steps 1 and 4 found for the window [`Self::prefetch`] or
    /// [`Self::prefetch_indexed`] last looked up, by entry.
    found: HashMap<CanonicalEntryId, Found>,
    current: EntryTarget,
    key_buf: Vec<u8>,
    ends: Vec<usize>,
}

#[derive(Debug, Clone, Default)]
struct QueueTarget {
    service: Option<ReString>,
    scope: Option<ReString>,
    /// The key of the lock the queue links to: a virtual object's key.
    lock_key: Option<ReString>,
}

impl QueueTarget {
    fn of(meta: &VQueueMetaRef<'_>) -> Self {
        Self {
            service: meta.service_name().map(ReString::from),
            scope: meta.scope.map(ReString::from),
            lock_key: match &meta.link {
                VQueueLinkRef::Lock(lock) => Some(ReString::from(lock.key())),
                _ => None,
            },
        }
    }
}

/// What steps 1 and 4 find of an entry beyond the service and the scope: an
/// invocation's handler, and its origin if the read resolves it.
#[derive(Debug, Clone, Default)]
struct Found {
    handler: Option<ReString>,
    service_key: Option<ReString>,
    invoked_by_service: Option<ReString>,
    limit_key: Option<ReString>,
}

impl Found {
    /// What `entry_by_created/1`'s value holds, its origin only if `fields`
    /// asks for it.
    fn indexed(value: &[u8], fields: TargetFields) -> Result<Self> {
        let value = EntryByCreatedValueRef::decode(value)?;
        let mut found = if fields == TargetFields::WithOrigin {
            Self::origin_of(&value)
        } else {
            Self::default()
        };
        found.handler = value.handler.map(ReString::from);
        Ok(found)
    }

    fn origin_of(value: &EntryByCreatedValueRef<'_>) -> Self {
        Self {
            handler: None,
            service_key: value.service_key.map(ReString::from),
            invoked_by_service: value.invoked_by_service.map(ReString::from),
            limit_key: value.limit_key.map(ReString::from),
        }
    }

    /// What a stored invocation status holds, as `sys_invocation_status`
    /// shows it: the handler, and the origin if `fields` asks for it.
    fn status(value: &[u8], fields: TargetFields) -> Result<Self> {
        let conversion = |error| StorageError::Conversion(anyhow::Error::from(error));
        let status = decode_invocation_status_lazy(value)?;
        let Some(target) = status.invocation_target().map_err(conversion)? else {
            return Ok(Self::default());
        };
        let mut found = Self {
            handler: Some(ReString::from(target.handler_name())),
            ..Self::default()
        };
        if fields == TargetFields::WithOrigin {
            found.service_key = target.key().map_err(conversion)?.map(ReString::from);
            found.invoked_by_service = invoked_by_service(&status).map_err(conversion)?;
            found.limit_key = limit_key(&status).map_err(conversion)?.map(ReString::from);
        }
        Ok(found)
    }

    /// A state mutation's: none but its object's key.
    fn state_mutation(key: Option<ReString>) -> Self {
        Self {
            service_key: key,
            ..Self::default()
        }
    }
}

impl EntryTargets {
    /// Resolves `fields` of each entry's target on `snapshot`.
    pub fn new(snapshot: ReadSnapshot, fields: TargetFields) -> Self {
        Self {
            snapshot,
            fields,
            created_index: None,
            queues: HashMap::new(),
            found: HashMap::new(),
            current: EntryTarget::default(),
            key_buf: Vec::new(),
            ends: Vec::new(),
        }
    }

    /// The target of the entry `source` names, from the first source of the
    /// module docs that holds it. It stays [`Self::current`] until the next.
    pub fn resolve(&mut self, source: TargetSource<'_>) -> Result<&EntryTarget> {
        let entry = match source {
            // 1. The index key and value, and `entry_by_created/1`'s value for
            // the origin a status index doesn't hold.
            TargetSource::Index(indexed) => {
                self.current.clone_from(&indexed.target);
                if let Some((id, created_at)) = indexed.lookup {
                    let service = indexed.target.service.as_deref();
                    let found = match self.prefetched(id) {
                        Some(found) => found,
                        None => match self.lookup_created(id, created_at, service)? {
                            Some(found) => found,
                            // 4. The invocation's status, or the state
                            // mutation's queue, which its status names.
                            None => self.fallback(id, None)?,
                        },
                    };
                    self.current.set_origin(found);
                }
                return Ok(&self.current);
            }
            TargetSource::Entry(entry) => entry,
        };
        // 2. The entry's own record holds no target yet. Once it stores the
        // service and the scope, take them from it here, and delete step 3.
        // 3. The queue's metadata: the service and the scope.
        let queue = self.queue(&entry.qid)?;
        let found = if !self.looks_up(entry.id) {
            Found::default()
        } else if let Some(found) = self.prefetched(entry.id) {
            found
        } else if let Some(found) =
            self.lookup_created(entry.id, entry.created_at, queue.service.as_deref())?
        {
            // 1. `entry_by_created/1`'s value.
            found
        } else {
            // 4. The invocation's status, or the state mutation's queue.
            self.fallback(entry.id, Some(&queue))?
        };
        self.current = EntryTarget {
            service: queue.service,
            handler: found.handler.clone(),
            scope: queue.scope,
            ..EntryTarget::default()
        };
        if self.fields == TargetFields::WithOrigin {
            self.current.set_origin(found);
        }
        Ok(&self.current)
    }

    /// The target [`Self::resolve`] returned last.
    pub fn current(&self) -> &EntryTarget {
        &self.current
    }

    /// Whether resolving entry `id`, found other than through an index, looks
    /// beyond its queue: for an invocation's handler, or for an origin.
    fn looks_up(&self, id: CanonicalEntryId) -> bool {
        match id.kind() {
            EntryKind::Invocation => self.fields >= TargetFields::Handler,
            _ => self.fields == TargetFields::WithOrigin,
        }
    }

    fn prefetched(&self, id: CanonicalEntryId) -> Option<Found> {
        self.found.get(&id).cloned()
    }

    /// Step 3: the service and the scope of the queue `qid`, from its metadata.
    ///
    /// HACK: exact only because a queue's ID hashes its service and scope
    /// (`restate_vqueues::util::generate_vqueue_id`), so every entry of a queue
    /// has its queue's. The intended source is the entry's own record (step 2).
    fn queue(&mut self, qid: &VQueueIdRef<'_>) -> Result<QueueTarget> {
        let qid = VQueueId::from_raw_bytes(&mut qid.as_raw_bytes());
        if let Some(queue) = self.queues.get(&qid) {
            return Ok(queue.clone());
        }
        let queue = self
            .snapshot
            .map_vqueue_meta_blocking(&qid, QueueTarget::of)?
            .unwrap_or_default();
        if self.queues.len() >= QUEUES {
            self.queues.clear();
        }
        self.queues.insert(qid, queue.clone());
        Ok(queue)
    }

    /// Step 1 for one entry: `entry_by_created/1`'s value of entry `id`,
    /// created at `created_at` for `service`, where the index is Complete on
    /// the snapshot and holds the entry.
    fn lookup_created(
        &mut self,
        id: CanonicalEntryId,
        created_at: UniqueTimestamp,
        service: Option<&str>,
    ) -> Result<Option<Found>> {
        let Some((scope, service)) =
            service.and_then(|service| Some((self.created_index()?, service)))
        else {
            return Ok(None);
        };
        self.key_buf.clear();
        created_key(id, created_at, service).encode_key(scope, &mut self.key_buf);
        let fields = self.fields;
        self.get(KeyKind::SecondaryIndex, |value| {
            Found::indexed(value, fields)
        })
    }

    /// Step 4 for one entry `id`: an invocation's status; a state mutation's
    /// object's key, which names the lock of its `queue`, looked up through the
    /// entry's status if not given.
    fn fallback(&mut self, id: CanonicalEntryId, queue: Option<&QueueTarget>) -> Result<Found> {
        match id.kind() {
            EntryKind::Invocation => {
                let Some(invocation) = id.to_base_entry_id().to_invocation_id() else {
                    return Ok(Found::default());
                };
                self.key_buf.clear();
                InvocationStatusKeys::key(&invocation).serialize_to(&mut self.key_buf);
                let fields = self.fields;
                Ok(self
                    .get(KeyKind::InvocationStatus, |value| {
                        Found::status(value, fields)
                    })?
                    .unwrap_or_default())
            }
            EntryKind::StateMutation => {
                let key = match queue {
                    Some(queue) => queue.lock_key.clone(),
                    None => self.state_mutation_queue(id)?.lock_key,
                };
                Ok(Found::state_mutation(key))
            }
            EntryKind::Unknown => Ok(Found::default()),
        }
    }

    /// The queue of a state mutation found through an index, which names no
    /// queue: the one its status names.
    fn state_mutation_queue(&mut self, id: CanonicalEntryId) -> Result<QueueTarget> {
        self.key_buf.clear();
        EntryStatusKey::from(id.to_base_entry_id()).serialize_to(&mut self.key_buf);
        let qid = self.get(KeyKind::VQueueEntryStatus, |mut value| {
            let header = RawStatusHeaderRef::decode_stored(&mut value)?;
            Ok(VQueueId::from_raw_bytes(&mut header.qid.as_raw_bytes()))
        })?;
        match qid {
            Some(qid) => self.queue(&VQueueIdRef::from(&qid)),
            None => Ok(QueueTarget::default()),
        }
    }

    /// `read` of the value of the key in `key_buf` in `kind`, if there is one.
    fn get<R>(&self, kind: KeyKind, read: impl FnOnce(&[u8]) -> Result<R>) -> Result<Option<R>> {
        self.snapshot.check_active()?;
        self.snapshot
            .storage_snapshot()
            .reader()
            .get_pinned(kind, &self.key_buf)
            .map_err(|error| StorageError::Generic(error.into()))?
            .map(|value| read(&value))
            .transpose()
    }

    /// `entry_by_created/1`'s scope, if the index is Complete on the snapshot.
    fn created_index(&mut self) -> Option<IndexScope> {
        *self
            .created_index
            .get_or_insert_with(|| EntryByCreated::scope(&self.snapshot.metadata()).ok())
    }

    /// Looks up at once what [`Self::resolve`] needs for `entries`, a window
    /// of statuses a read fetched together: the queues it doesn't keep yet,
    /// with one multi-get, and the rest of the entries' targets, with one
    /// multi-get of `entry_by_created/1`, and of the statuses for the
    /// invocations it doesn't serve.
    pub(crate) fn prefetch(&mut self, entries: &[EntryRef<'_>]) -> Result<()> {
        self.found.clear();
        if self.queues.len() + entries.len() > QUEUES {
            self.queues.clear();
        }
        // 3. The queues, in key order: see `Self::queue`.
        let mut queues: Vec<_> = entries
            .iter()
            .map(|entry| VQueueId::from_raw_bytes(&mut entry.qid.as_raw_bytes()))
            .filter(|qid| !self.queues.contains_key(qid))
            .collect();
        queues.sort_unstable();
        queues.dedup();
        self.start_keys();
        for qid in &queues {
            MetaKey::from(qid).serialize_to(&mut self.key_buf);
            self.ends.push(self.key_buf.len());
        }
        let mut found = vec![QueueTarget::default(); queues.len()];
        self.multi_get(KeyKind::VQueueMeta, true, |slot, value| {
            let meta =
                VQueueMetaRef::decode_borrowed(value).map_err(StorageError::BilrostDecode)?;
            found[slot] = QueueTarget::of(&meta);
            Ok(())
        })?;
        self.queues.extend(queues.into_iter().zip(found));

        // 1. The entries' values in `entry_by_created/1`, then 4.
        let lookups: Vec<_> = entries
            .iter()
            .filter(|entry| self.looks_up(entry.id))
            .map(|entry| {
                let qid = VQueueId::from_raw_bytes(&mut entry.qid.as_raw_bytes());
                let queue = self.queues.get(&qid).cloned().unwrap_or_default();
                (entry.id, entry.created_at, queue)
            })
            .collect();
        let missed = self.prefetch_created(
            lookups
                .iter()
                .map(|(id, created_at, queue)| (*id, *created_at, queue.service.as_deref())),
        )?;
        let queues: HashMap<_, _> = lookups
            .into_iter()
            .filter(|(id, ..)| id.kind() == EntryKind::StateMutation)
            .map(|(id, _, queue)| (id, queue))
            .collect();
        self.prefetch_fallback(missed, |id| queues.get(&id).cloned())
    }

    /// As [`Self::prefetch`], for the `targets` of a window a read fetched
    /// through a status index: the origins they don't hold, if the read
    /// resolves them. A state mutation's is left to [`Self::resolve`] if
    /// `entry_by_created/1` doesn't hold it.
    pub(crate) fn prefetch_indexed(&mut self, targets: &[IndexedTarget]) -> Result<()> {
        self.found.clear();
        let missed = self.prefetch_created(targets.iter().filter_map(|indexed| {
            let (id, created_at) = indexed.lookup?;
            Some((id, created_at, indexed.target.service.as_deref()))
        }))?;
        self.prefetch_fallback(missed, |_| None)
    }

    /// Step 1 for a window: looks up `entries`' values in `entry_by_created/1`,
    /// each an entry, its creation time and its service, with one multi-get.
    /// Returns the entries it didn't find.
    fn prefetch_created<'a>(
        &mut self,
        entries: impl Iterator<Item = (CanonicalEntryId, UniqueTimestamp, Option<&'a str>)>,
    ) -> Result<Vec<CanonicalEntryId>> {
        let mut missed = Vec::new();
        let mut keyed = Vec::new();
        self.start_keys();
        let scope = self.created_index();
        for (id, created_at, service) in entries {
            match scope.zip(service) {
                Some((scope, service)) => {
                    created_key(id, created_at, service).encode_key(scope, &mut self.key_buf);
                    self.ends.push(self.key_buf.len());
                    keyed.push(id);
                }
                None => missed.push(id),
            }
        }
        let mut found = vec![None; keyed.len()];
        let fields = self.fields;
        self.multi_get(KeyKind::SecondaryIndex, false, |slot, value| {
            found[slot] = Some(Found::indexed(value, fields)?);
            Ok(())
        })?;
        for (id, value) in keyed.into_iter().zip(found) {
            match value {
                Some(value) => {
                    self.found.insert(id, value);
                }
                None => missed.push(id),
            }
        }
        Ok(missed)
    }

    /// Step 4 for a window: the statuses of the `missed` invocations, a few
    /// per multi-get, and the keys of the missed state mutations whose queue
    /// `queue` gives.
    fn prefetch_fallback(
        &mut self,
        missed: Vec<CanonicalEntryId>,
        queue: impl Fn(CanonicalEntryId) -> Option<QueueTarget>,
    ) -> Result<()> {
        let mut invocations = Vec::new();
        for id in missed {
            match id.kind() {
                EntryKind::Invocation => invocations.push(id),
                EntryKind::StateMutation => {
                    if let Some(queue) = queue(id) {
                        self.found.insert(id, Found::state_mutation(queue.lock_key));
                    }
                }
                EntryKind::Unknown => {}
            }
        }
        // Statuses can hold large outputs: a few per multi-get.
        for ids in invocations.chunks(InvocationStatusKeys::BATCH_SIZE.get()) {
            self.start_keys();
            let ids: Vec<_> = ids
                .iter()
                .filter_map(|id| Some((*id, id.to_base_entry_id().to_invocation_id()?)))
                .collect();
            for (_, invocation) in &ids {
                InvocationStatusKeys::key(invocation).serialize_to(&mut self.key_buf);
                self.ends.push(self.key_buf.len());
            }
            let mut found = vec![Found::default(); ids.len()];
            let fields = self.fields;
            self.multi_get(KeyKind::InvocationStatus, false, |slot, value| {
                found[slot] = Found::status(value, fields)?;
                Ok(())
            })?;
            self.found
                .extend(ids.into_iter().map(|(id, _)| id).zip(found));
        }
        Ok(())
    }

    fn start_keys(&mut self) {
        self.key_buf.clear();
        self.ends.clear();
    }

    /// Fetches the keys in `key_buf`, each ending at its `ends`, from `kind`
    /// with one multi-get, and calls `found` with each one's slot and value.
    fn multi_get(
        &self,
        kind: KeyKind,
        sorted: bool,
        mut found: impl FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if self.ends.is_empty() {
            return Ok(());
        }
        self.snapshot.check_active()?;
        let keys = std::iter::once(0)
            .chain(self.ends.iter().copied())
            .zip(self.ends.iter().copied())
            .map(|(start, end)| &self.key_buf[start..end]);
        let reader = self.snapshot.storage_snapshot().reader();
        let values = reader
            .multi_get_pinned(kind, keys, sorted)
            .map_err(|error| StorageError::Generic(error.into()))?;
        for slot in 0..self.ends.len() {
            if let Some(value) = values
                .get(slot)
                .map_err(|error| StorageError::Generic(error.into()))?
            {
                found(slot, value)?;
            }
        }
        Ok(())
    }
}

/// Entry `id`'s key in `entry_by_created/1`, created at `created_at` for
/// `service`, as its writes build it.
fn created_key(
    id: CanonicalEntryId,
    created_at: UniqueTimestamp,
    service: &str,
) -> impl SecondaryIndexKey<Index = EntryByCreated> + '_ {
    EntryByCreatedKey::borrowed(
        Reverse(hour_bucket(created_at)),
        service,
        Reverse(created_at),
        id,
    )
}
