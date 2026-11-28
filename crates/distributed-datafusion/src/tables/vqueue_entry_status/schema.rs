// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_partition_store::vqueue_table::{
    CreatedRead, StageReads, StatusCreatedRead, StatusTransitionedRead,
};
use restate_storage_api::vqueue_table::Stage;
use restate_storage_query_api::tables::index::{
    EntryByQueue, EntryStatusByCreated, EntryStatusByStatusCreated, EntryStatusByStatusTransitioned,
};
use restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatus;

use crate::access::{CompleteIndex, IndexAccess, Narrowing};

crate::tables::table_adapter!(pub(crate) SysVqueueEntryStatusTable, SysVqueueEntryStatusBuilder, VqueueEntryStatus);

impl crate::sharding::PartitionSource for SysVqueueEntryStatusTable {
    const PRIMARY_ACCESS: Option<crate::access::SelectPrimary> = Some(super::read::select_primary);
    // In this order (see `crate::access`): a few queues read the stage tables;
    // entries of some stages and statuses, active ones newest created first and
    // finished ones newest finished first included, read a status index, in its
    // order or, for a query its keys hold and bound in time, its keys alone; a
    // few stages otherwise read the stage tables; any other newest or oldest
    // entries read the creation index.
    const INDEXES: &'static [IndexAccess<Self::Schema>] = &[
        IndexAccess::of::<QueueIndex>(),
        IndexAccess::of::<StatusCreatedIndex>(),
        IndexAccess::of::<StatusTransitionedIndex>(),
        IndexAccess::of::<StageIndex>(),
        // Last: it holds every entry, so a stage or status condition reads the
        // tighter indexes above first.
        IndexAccess::of::<CreatedIndex>(),
    ];
    const ORDERS: &'static [restate_storage_query_api::ordering::NativeOrder] =
        <restate_partition_store::vqueue_table::EntryStatusRecords as restate_storage_query_api::Table>::NATIVE_ORDERS;
    const ID_COLUMN: Option<
        restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatusColumn,
    > = Some(
        restate_storage_query_api::tables::vqueue_entry_status::VqueueEntryStatusColumn::EntryId,
    );
}

/// The scheduler's stage tables, `vqueue_stages`, for a few queues, before any
/// other index.
pub(crate) struct QueueIndex;

impl CompleteIndex for QueueIndex {
    type Index = EntryByQueue;
    type Reader = StageReads;
    /// Only for a list of queues, whose entries are taken to be few, which is
    /// not a measurement; a list of stages is the next entry's.
    const NARROWED_BY: Narrowing = Narrowing::Points;
}

/// The stage tables again, for a few stages, after the status indexes, which
/// read stages in their order.
pub(crate) struct StageIndex;

impl CompleteIndex for StageIndex {
    type Index = EntryByQueue;
    type Reader = StageReads;
    /// Only for a list of stages; a list of queues is the first entry's.
    const NARROWED_BY: Narrowing = Narrowing::Lanes;
    /// `finished` retains most entries, which a read that fetches statuses
    /// would fetch by random lookups.
    const BULK_LANES: &'static [Stage] = &[Stage::Finished];
}

/// Entries of some stages and statuses, newest created first, through
/// `entry_by_status_created/1`, as the UI's invocation list asks:
///
/// ```sql
/// SELECT v.entry_id AS id FROM sys_vqueues v
/// WHERE v.stage = 'finished' AND v.status IN ('succeeded', 'failed', 'cancelled', 'killed')
/// ORDER BY v.created_at DESC NULLS LAST LIMIT 250
/// ```
pub(crate) struct StatusCreatedIndex;

impl CompleteIndex for StatusCreatedIndex {
    type Index = EntryStatusByStatusCreated;
    type Reader = StatusCreatedRead;
}

/// Entries of some stages and statuses, newest transitioned first, through
/// `entry_by_status_transitioned/1`, such as the finished entries newest
/// finished first:
///
/// ```sql
/// SELECT … FROM sys_vqueue_entry_status
/// WHERE stage = 'finished' [AND status IN ('failed', 'killed')]
/// ORDER BY transitioned_at DESC
/// LIMIT 50
/// ```
pub(crate) struct StatusTransitionedIndex;

impl CompleteIndex for StatusTransitionedIndex {
    type Index = EntryStatusByStatusTransitioned;
    type Reader = StatusTransitionedRead;
    /// Not for a LIMIT without an ORDER BY, as before the policy was generic;
    /// no reason was recorded, so it is kept until judged on its own.
    const LIMIT_WITHOUT_ORDER: bool = false;
}

/// Entries of every stage, newest created first, through `entry_by_created/1`,
/// which holds a key for every entry, as the UI's entry list asks:
///
/// ```sql
/// SELECT v.entry_id AS id FROM sys_vqueues v
/// ORDER BY v.created_at DESC NULLS LAST LIMIT 250
/// ```
pub(crate) struct CreatedIndex;

impl CompleteIndex for CreatedIndex {
    type Index = EntryStatusByCreated;
    type Reader = CreatedRead;
    /// Not for its keys alone without an ordered demand, as before the policy
    /// was generic; no reason was recorded, so it is kept until judged on its
    /// own.
    const COVERED_WITHOUT_DEMAND: bool = false;
}
