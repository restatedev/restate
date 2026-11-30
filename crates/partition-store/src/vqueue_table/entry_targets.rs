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
//! service it targets, its handler and its scope.
//!
//! An entry's own record holds none of them: its metadata holds its pinned
//! deployment, memory and retries. So every read that shows them asks
//! [`EntryTargets::resolve`], which takes them from the first of these that
//! holds them:
//!
//! 1. **The index key and value**, when the read goes through an entry index:
//!    each key holds the service, its value the handler and the scope
//!    ([`EntryTargetValue`](super::EntryTargetValue)). No lookup.
//! 2. **The entry's own record**, which holds no target today. Once it stores
//!    the service and the scope, this step takes them from it, and step 3 goes.
//! 3. **The queue's metadata**, for the service and the scope. A stand-in for
//!    step 2, exact only because a queue's ID hashes its service and scope.
//!    Entries of a queue repeat, so a read keeps the queues it looked up, and a
//!    read that fetches statuses in windows looks up a window's at once.
//! 4. **The handler** of an invocation: `entry_by_created/1`'s value where
//!    that index is Complete on the snapshot, its key built from the entry's
//!    creation time, service and incarnation; otherwise the invocation's
//!    status. A state mutation has none.
//!
//! ```text
//! read through an entry index ─▶ 1. key: service; value: handler, scope
//! any other read ──────────────▶ 2. the entry's record: nothing yet
//!                                3. the queue's metadata: service, scope
//!                                4. entry_by_created/1's value, or the
//!                                   invocation's status: handler
//! ```

use std::cmp::Reverse;
use std::collections::HashMap;

use bilrost::BorrowedMessage;

use restate_clock::UniqueTimestamp;
use restate_storage_api::StorageError;
use restate_storage_api::vqueue_table::RawStatusHeaderRef;
use restate_storage_api::vqueue_table::metadata::VQueueMetaRef;
use restate_types::ServiceName;
use restate_types::identifiers::BaseEntryId;
use restate_types::vqueues::{CanonicalEntryId, EntryKind, VQueueId, VQueueIdRef};
use restate_util_string::ReString;

use crate::index::{IndexValueRef, SecondaryIndex, SecondaryIndexKey};
use crate::invocation_status_table::{InvocationStatusKeys, decode_invocation_status_lazy};
use crate::keys::header::IndexScope;
use crate::keys::{EncodeTableKey, KeyKind};
use crate::table::MultiGetTable;
use crate::{ReadSnapshot, Result};

use super::entry_index::{EntryByCreated, EntryByCreatedKey, EntryTargetValueRef, hour_bucket};
use super::metadata::MetaKey;

/// An entry's target as queries show it ([`EntryTargets`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EntryTarget {
    /// The service: an invocation's, or the virtual object's whose state a
    /// state mutation changes.
    pub service: Option<ReString>,
    /// An invocation's handler; none for a state mutation.
    pub handler: Option<ReString>,
    /// The target's scope; none when unscoped.
    pub scope: Option<ReString>,
}

impl EntryTarget {
    /// What an entry index holds: its key's `service`, and the handler and the
    /// scope in its `value`.
    pub(super) fn indexed(service: ServiceName, value: &[u8]) -> Result<Self> {
        let value = EntryTargetValueRef::decode(value)?;
        Ok(Self {
            service: Some(service.into()),
            handler: value.handler.map(ReString::from),
            scope: value.scope.map(ReString::from),
        })
    }
}

/// What a read that goes through no entry index knows of an entry, for steps 3
/// and 4: its queue, its incarnation and when it was created.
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
    Index(&'a EntryTarget),
    /// Another way.
    Entry(EntryRef<'a>),
}

/// The most queues a read keeps: past them, it forgets them and starts over.
const QUEUES: usize = 1024;

/// Resolves the targets of one read's entries on its snapshot, in the order of
/// the module docs, keeping what it looked up for the entries that follow.
pub struct EntryTargets {
    snapshot: ReadSnapshot,
    /// `entry_by_created/1`, where it is Complete on the snapshot; `None` until
    /// first asked.
    created_index: Option<Option<IndexScope>>,
    /// Each queue's service and scope, as its metadata holds them.
    queues: HashMap<VQueueId, QueueTarget>,
    /// The handlers [`Self::prefetch`] fetched for its window, by entry.
    handlers: HashMap<CanonicalEntryId, Option<ReString>>,
    current: EntryTarget,
    key_buf: Vec<u8>,
    ends: Vec<usize>,
}

#[derive(Debug, Clone, Default)]
struct QueueTarget {
    service: Option<ReString>,
    scope: Option<ReString>,
}

impl QueueTarget {
    fn of(meta: &VQueueMetaRef<'_>) -> Self {
        Self {
            service: meta.service_name().map(ReString::from),
            scope: meta.scope.map(ReString::from),
        }
    }
}

impl EntryTargets {
    pub fn new(snapshot: ReadSnapshot) -> Self {
        Self {
            snapshot,
            created_index: None,
            queues: HashMap::new(),
            handlers: HashMap::new(),
            current: EntryTarget::default(),
            key_buf: Vec::new(),
            ends: Vec::new(),
        }
    }

    /// The target of the entry `source` names, from the first source of the
    /// module docs that holds it. It stays [`Self::current`] until the next.
    pub fn resolve(&mut self, source: TargetSource<'_>) -> Result<&EntryTarget> {
        let entry = match source {
            // 1. The index key and value: no lookup.
            TargetSource::Index(target) => {
                self.current.clone_from(target);
                return Ok(&self.current);
            }
            TargetSource::Entry(entry) => entry,
        };
        // 2. The entry's own record holds no target yet. Once it stores the
        // service and the scope, take them from it here, and delete step 3.
        // 3. The queue's metadata: the service and the scope.
        let queue = self.queue(&entry.qid)?;
        // 4. The handler.
        let handler = self.handler(&entry, queue.service.as_deref())?;
        self.current = EntryTarget {
            service: queue.service,
            handler,
            scope: queue.scope,
        };
        Ok(&self.current)
    }

    /// The target [`Self::resolve`] returned last.
    pub fn current(&self) -> &EntryTarget {
        &self.current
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

    /// Step 4: an invocation's handler, through `entry_by_created/1` where it
    /// is Complete and holds the entry, otherwise from the invocation's status.
    /// A state mutation has none.
    fn handler(&mut self, entry: &EntryRef<'_>, service: Option<&str>) -> Result<Option<ReString>> {
        if entry.id.kind() != EntryKind::Invocation {
            return Ok(None);
        }
        if let Some(handler) = self.handlers.get(&entry.id) {
            return Ok(handler.clone());
        }
        let index = service.and_then(|service| Some((self.created_index()?, service)));
        self.snapshot.check_active()?;
        let reader = self.snapshot.storage_snapshot().reader();
        if let Some((scope, service)) = index {
            self.key_buf.clear();
            created_key(entry, service).encode_key(scope, &mut self.key_buf);
            if let Some(value) = reader
                .get_pinned(KeyKind::SecondaryIndex, &self.key_buf)
                .map_err(|error| StorageError::Generic(error.into()))?
            {
                return indexed_handler(&value);
            }
        }
        let Some(id) = entry.id.to_base_entry_id().to_invocation_id() else {
            return Ok(None);
        };
        self.key_buf.clear();
        InvocationStatusKeys::key(&id).serialize_to(&mut self.key_buf);
        reader
            .get_pinned(KeyKind::InvocationStatus, &self.key_buf)
            .map_err(|error| StorageError::Generic(error.into()))?
            .map_or(Ok(None), |value| status_handler(&value))
    }

    /// `entry_by_created/1`'s scope, if the index is Complete on the snapshot.
    fn created_index(&mut self) -> Option<IndexScope> {
        *self
            .created_index
            .get_or_insert_with(|| EntryByCreated::scope(&self.snapshot.metadata()).ok())
    }

    /// Looks up at once what [`Self::resolve`] needs for `entries`, a window
    /// of statuses a read fetched together: the queues it doesn't keep yet,
    /// with one multi-get, and the invocations' handlers, with one multi-get
    /// of the index, and of the statuses for those it doesn't serve.
    pub(crate) fn prefetch(&mut self, entries: &[EntryRef<'_>]) -> Result<()> {
        self.handlers.clear();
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

        // 4. The handlers, through the index where it is Complete.
        let invocations: Vec<_> = entries
            .iter()
            .filter(|entry| entry.id.kind() == EntryKind::Invocation)
            .collect();
        let (mut by_index, mut by_status) = (Vec::new(), Vec::new());
        self.start_keys();
        if let Some(scope) = self.created_index() {
            for entry in &invocations {
                let qid = VQueueId::from_raw_bytes(&mut entry.qid.as_raw_bytes());
                match self
                    .queues
                    .get(&qid)
                    .and_then(|queue| queue.service.clone())
                {
                    Some(service) => {
                        created_key(entry, &service).encode_key(scope, &mut self.key_buf);
                        self.ends.push(self.key_buf.len());
                        by_index.push(entry.id);
                    }
                    None => by_status.push(entry.id),
                }
            }
        } else {
            by_status.extend(invocations.iter().map(|entry| entry.id));
        }
        let mut found = vec![None; by_index.len()];
        self.multi_get(KeyKind::SecondaryIndex, false, |slot, value| {
            found[slot] = Some(indexed_handler(value)?);
            Ok(())
        })?;
        for (id, handler) in by_index.into_iter().zip(found) {
            match handler {
                Some(handler) => {
                    self.handlers.insert(id, handler);
                }
                None => by_status.push(id),
            }
        }
        // Statuses can hold large outputs: a few per multi-get.
        for ids in by_status.chunks(InvocationStatusKeys::BATCH_SIZE.get()) {
            self.start_keys();
            let ids: Vec<_> = ids
                .iter()
                .filter_map(|id| Some((*id, id.to_base_entry_id().to_invocation_id()?)))
                .collect();
            for (_, invocation) in &ids {
                InvocationStatusKeys::key(invocation).serialize_to(&mut self.key_buf);
                self.ends.push(self.key_buf.len());
            }
            let mut found = vec![None; ids.len()];
            self.multi_get(KeyKind::InvocationStatus, false, |slot, value| {
                found[slot] = status_handler(value)?;
                Ok(())
            })?;
            self.handlers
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

/// `entry`'s key in `entry_by_created/1`, as its writes build it.
fn created_key<'a>(
    entry: &EntryRef<'_>,
    service: &'a str,
) -> impl SecondaryIndexKey<Index = EntryByCreated> + 'a {
    EntryByCreatedKey::borrowed(
        Reverse(hour_bucket(entry.created_at)),
        service,
        Reverse(entry.created_at),
        entry.id,
    )
}

/// The handler an entry index's value holds.
fn indexed_handler(value: &[u8]) -> Result<Option<ReString>> {
    Ok(EntryTargetValueRef::decode(value)?
        .handler
        .map(ReString::from))
}

/// The handler a stored invocation status names.
fn status_handler(value: &[u8]) -> Result<Option<ReString>> {
    let target = decode_invocation_status_lazy(value)?
        .invocation_target()
        .map_err(|error| StorageError::Conversion(error.into()))?;
    Ok(target.map(|target| ReString::from(target.handler_name())))
}
