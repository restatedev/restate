// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::LimitKey;
use restate_types::identifiers::BaseEntryId;
use restate_types::invocation::Source;
use restate_types::vqueues::{EntryTargetRef, VQueueId};
use restate_util_string::ReString;

use super::stats::EntryStatistics;
use super::{EntryKey, EntryMetadata, EntryStatusHeader, EntryValue, Stage, Status};
use crate::migration_job::MigrationJobIds;

/// Queue, target and origin shared by both sides of an entry mutation.
///
/// None may change during an update. The target and the origin are supplied
/// by the caller; they are not part of the persisted entry status header.
/// Every write passes the entry's own: a write that adds the entry to an index
/// still being built records them there, an update's included.
#[derive(Debug)]
pub struct EntryContext<'a> {
    pub qid: &'a VQueueId,
    pub target: &'a EntryTargetRef<'a>,
    pub origin: EntryOrigin<'a>,
}

/// How an entry's invocation was invoked, beyond its target: the service of
/// the invocation that invoked it, and its limit key. Fixed when the entry is
/// created, like its target.
///
/// For example, a call from `Edge/route` to `Utils/run` with limit key
/// `tenant-a/eu` has the origin `{ invoked_by_service: "Edge", limit_key:
/// tenant-a/eu }`; the same call from an ingress request `{ None, None }`. A
/// state mutation has neither ([`EntryOrigin::default`]).
#[derive(Debug, Clone, Copy)]
pub struct EntryOrigin<'a> {
    /// The service of the invocation that invoked this one, if a service did:
    /// `invoked_by_service_name` in `sys_invocation_status`.
    pub invoked_by_service: Option<&'a str>,
    /// The invocation's limit key; [`LimitKey::None`] without one.
    pub limit_key: &'a LimitKey<ReString>,
}

/// The limit key of an entry without one.
static NO_LIMIT_KEY: LimitKey<ReString> = LimitKey::None;

impl Default for EntryOrigin<'_> {
    /// No caller service and no limit key: a state mutation's origin.
    fn default() -> Self {
        Self {
            invoked_by_service: None,
            limit_key: &NO_LIMIT_KEY,
        }
    }
}

impl<'a> EntryOrigin<'a> {
    /// The origin of an invocation invoked by `source` with `limit_key`.
    pub fn of(source: &'a Source, limit_key: &'a LimitKey<ReString>) -> Self {
        Self {
            invoked_by_service: match source {
                Source::Service(_, caller) => Some(&caller.service_name()[..]),
                Source::Ingress(_)
                | Source::Subscription(_)
                | Source::RestartAsNew(_)
                | Source::Ingestion
                | Source::Internal => None,
            },
            limit_key,
        }
    }
}

/// A complete logical entry status, borrowing its existing components.
#[derive(Debug, Clone, Copy)]
pub struct EntryStateRef<'a> {
    pub stage: Stage,
    pub status: Status,
    pub entry_key: &'a EntryKey,
    pub metadata: &'a EntryMetadata,
    pub stats: &'a EntryStatistics,
}

impl<'a> EntryStateRef<'a> {
    pub fn from_value(stage: Stage, entry_key: &'a EntryKey, value: &'a EntryValue) -> Self {
        Self {
            stage,
            status: value.status,
            entry_key,
            metadata: &value.metadata,
            stats: &value.stats,
        }
    }

    pub fn from_header(header: &'a impl EntryStatusHeader) -> Self {
        Self {
            stage: header.stage(),
            status: header.status(),
            entry_key: header.entry_key(),
            metadata: header.metadata(),
            stats: header.stats(),
        }
    }

    pub fn base_entry_id(&self, context: &EntryContext<'_>) -> BaseEntryId {
        self.entry_key
            .entry_id()
            .to_base_id(context.qid.partition_key())
    }
}

/// The before-image of an update or deletion: a stored entry status together
/// with its migration-job tokens (see [`MigrationJobIds`]), which say which
/// unfinished jobs already reflect the entry.
///
/// Built only from a header, so the stored tokens travel with the logical
/// state. It does not prove that the header is current: callers read it after
/// any earlier write to the entry in the same transaction.
#[derive(Debug, Clone, Copy)]
pub struct StoredEntryRef<'a> {
    state: EntryStateRef<'a>,
    touched_by: MigrationJobIds<'a>,
}

impl<'a> StoredEntryRef<'a> {
    pub fn from_header(header: &'a impl EntryStatusHeader) -> Self {
        Self {
            state: EntryStateRef::from_header(header),
            touched_by: header.touched_by(),
        }
    }

    pub fn state(&self) -> &EntryStateRef<'a> {
        &self.state
    }

    pub fn touched_by(&self) -> MigrationJobIds<'a> {
        self.touched_by
    }
}

/// One source mutation. Before-images must include earlier writes in the same
/// transaction; absence is represented only by insertion or deletion.
#[derive(Debug)]
pub enum EntryChange<'a> {
    Insert {
        after: EntryStateRef<'a>,
    },
    Update {
        before: StoredEntryRef<'a>,
        after: EntryStateRef<'a>,
    },
    Delete {
        before: StoredEntryRef<'a>,
    },
}

impl<'a> EntryChange<'a> {
    pub fn before(&self) -> Option<&EntryStateRef<'a>> {
        self.stored_before().map(StoredEntryRef::state)
    }

    /// The before-image with its stored tokens; `None` for insertions.
    pub fn stored_before(&self) -> Option<&StoredEntryRef<'a>> {
        match self {
            Self::Insert { .. } => None,
            Self::Update { before, .. } | Self::Delete { before } => Some(before),
        }
    }

    pub fn after(&self) -> Option<&EntryStateRef<'a>> {
        match self {
            Self::Delete { .. } => None,
            Self::Insert { after } | Self::Update { after, .. } => Some(after),
        }
    }
}
