// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Each index read described from its declaration ([`describe`]) states what
//! the planner's hand-written hooks stated before the policy read
//! descriptions, for every (index × table) pair, pinned here: the order, the
//! columns a read writes from the index alone, the first release that reads it,
//! and whether reads wait for index reads to be switched on. Since then, the
//! invocations' reader writes the columns their keys hold from the keys alone,
//! and entries show their targets, which every entry index's keys and values
//! hold, and how they were invoked, which `entry_by_created/1`'s values hold.

use restate_partition_store::index::RegisteredIndex;
use restate_partition_store::invocation_status_table::EntryIndexRead;
use restate_partition_store::vqueue_table::{
    CreatedRead, EntryByStatusCreatedKey, EntryByStatusTransitionedKey, StageReads,
    StatusCreatedRead, StatusTransitionedRead,
};
use restate_storage_api::vqueue_table::Stage;
use restate_storage_query_api::tables::index::{
    EntryByCreated, EntryByCreatedDomains, EntryByQueue, EntryByQueueDomains, EntryByStatusCreated,
    EntryByStatusCreatedDomains, EntryByStatusTransitioned, EntryByStatusTransitionedDomains,
    EntryStatusByCreated, EntryStatusByCreatedDomains, EntryStatusByStatusCreated,
    EntryStatusByStatusCreatedDomains, EntryStatusByStatusTransitioned,
    EntryStatusByStatusTransitionedDomains,
};
use restate_storage_query_api::tables::invocation_status::{
    InvocationStatus, InvocationStatusColumn,
};
use restate_storage_query_api::tables::vqueue_entry_status::{
    VqueueEntryStatus, VqueueEntryStatusColumn,
};
use restate_types::vqueues::VQueueId;

use super::*;

/// What a pair states: its index, version, gate, the lanes it keeps of all for
/// one restriction, its order (column, descending, never NULL) and the columns
/// it covers, sorted by name.
#[derive(Debug, PartialEq, Eq)]
struct Facts {
    index: &'static str,
    introduced: SemanticRestateVersion,
    gated: bool,
    lanes: Option<(usize, usize)>,
    order: Option<(&'static str, bool, bool)>,
    covers: Vec<&'static str>,
}

/// What `describe` derives for view `V`, read by `R`, and `restriction`.
fn described<V: ViewBinding, R: ViewReader<V>>(restriction: Selection<V>) -> Facts {
    let tag = <V::Primary as SelectionSchema>::tag;
    let all = describe::<V, R>(&Selection::All.into());
    let mut covers: Vec<_> = all.covers.iter().map(|&column| tag(column)).collect();
    covers.sort_unstable();
    Facts {
        index: all.index,
        introduced: all.introduced,
        gated: all.gated,
        lanes: describe::<V, R>(&restriction.into())
            .lanes
            .map(|lanes| (lanes.kept, lanes.total)),
        order: all
            .order
            .map(|order| (tag(order.column), order.descending, order.never_null)),
        covers,
    }
}

/// The facts the planner's hooks stated by hand for a pair of index `I` of the
/// registry, introduced and gated with it: the lanes they counted, the order
/// and the covered columns, by name ([`tags`], [`invocation_tags`]).
fn pinned<I: RegisteredIndex>(
    lanes: Option<(usize, usize)>,
    order: Option<(&'static str, bool, bool)>,
    covers: Vec<&'static str>,
) -> Facts {
    Facts {
        index: I::DEFINITION,
        introduced: I::INTRODUCED,
        gated: true,
        lanes,
        order,
        covers,
    }
}

/// `columns`' names, sorted.
fn tags(columns: &[VqueueEntryStatusColumn]) -> Vec<&'static str> {
    let mut tags: Vec<_> = columns
        .iter()
        .map(|&column| VqueueEntryStatus::tag(column))
        .collect();
    tags.sort_unstable();
    tags
}

/// `columns`' names, sorted.
fn invocation_tags(columns: &[InvocationStatusColumn]) -> Vec<&'static str> {
    let mut tags: Vec<_> = columns
        .iter()
        .map(|&column| InvocationStatus::tag(column))
        .collect();
    tags.sort_unstable();
    tags
}

/// The columns both entry indexes' keys and values hold of an invocation:
/// what its reference gives, but not its `canonical_id`, which the
/// invocation's status may lack (TODO(canonical_id) at the view's reference),
/// its service, handler and scope, and when it was created.
const INVOCATION_COVERS: &[InvocationStatusColumn] = {
    use InvocationStatusColumn::*;
    &[
        Id,
        PartitionKey,
        TargetServiceName,
        TargetHandlerName,
        Scope,
        CreatedAt,
    ]
};

/// The columns only `entry_by_created/1`'s value holds of an invocation: how
/// it was invoked.
const INVOCATION_ORIGIN: &[InvocationStatusColumn] = {
    use InvocationStatusColumn::*;
    &[TargetServiceKey, InvokedByServiceName, LimitKey]
};

/// The columns only `entry_by_created/1`'s value holds of an entry: how its
/// invocation was invoked.
const ENTRY_ORIGIN: &[VqueueEntryStatusColumn] = {
    use VqueueEntryStatusColumn::*;
    &[TargetServiceKey, InvokedByServiceName, LimitKey]
};

/// The columns every entry index's keys and values hold of an entry: what its
/// reference gives, and its target.
const ENTRY_COVERS: &[VqueueEntryStatusColumn] = {
    use VqueueEntryStatusColumn::*;
    &[
        PartitionKey,
        EntryId,
        CanonicalId,
        SequenceNumber,
        EntryKind,
        TargetServiceName,
        TargetHandlerName,
        Scope,
    ]
};

/// The columns of a status index's keys and values, `time` being the index's.
fn status_covers(time: VqueueEntryStatusColumn) -> Vec<VqueueEntryStatusColumn> {
    use VqueueEntryStatusColumn::*;
    [ENTRY_COVERS, &[Stage, Status, time]].concat()
}

/// The columns a stage record holds exactly as its entry status does: its
/// key's, and its value's status and statistics, not the metadata.
const STAGE_COVERS: &[VqueueEntryStatusColumn] = {
    use VqueueEntryStatusColumn::*;
    &[
        PartitionKey,
        EntryId,
        VqueueId,
        Stage,
        Status,
        HasLock,
        NextAt,
        SequenceNumber,
        EntryKind,
        CreatedAt,
        TransitionedAt,
        NumAttempts,
        NumErrors,
        NumPauses,
        NumSuspensions,
        NumYields,
        FirstAttemptAt,
        LatestAttemptAt,
        FirstRunnableAt,
        LatestAttemptBlockedOnInvokerConcurrency,
        LatestAttemptBlockedOnThrottlingRules,
        LatestAttemptBlockedOnInvokerThrottling,
        LatestAttemptBlockedOnInvokerMemory,
        LatestAttemptBlockedOnConcurrencyRules,
        LatestAttemptBlockedOnLock,
        LatestAttemptBlockedOnDeploymentConcurrency,
        TotalBlockedOnInvokerConcurrency,
        TotalBlockedOnThrottlingRules,
        TotalBlockedOnInvokerThrottling,
        TotalBlockedOnInvokerMemory,
        TotalBlockedOnConcurrencyRules,
        TotalBlockedOnLock,
        TotalBlockedOnDeploymentConcurrency,
        CanonicalId,
    ]
};

#[test]
fn descriptions_state_what_the_planner_hooks_stated() {
    use VqueueEntryStatusColumn::{CreatedAt, TargetServiceName, TransitionedAt};
    use restate_partition_store::vqueue_table::{
        EntryByCreated as StoredCreated, EntryByStatusCreated as StoredStatusCreated,
        EntryByStatusTransitioned as StoredStatusTransitioned,
    };

    // Finished: 10 of the status indexes' 50 lanes.
    let finished = || Domain::values([Stage::Finished]);
    let finished_lanes = |kept| Some((kept, 50));
    let newest = |column| Some((column, true, true));

    // P1: `entry_by_created/1` for invocations.
    let invocations = EntryByCreatedDomains::default();
    assert_eq!(
        described::<EntryByCreated, EntryIndexRead>(invocations.to_selection()),
        pinned::<StoredCreated>(
            None,
            newest("created_at"),
            invocation_tags(&[INVOCATION_COVERS, INVOCATION_ORIGIN].concat())
        ),
        "P1"
    );
    // P2: `entry_by_created/1` for entries.
    let entries = EntryStatusByCreatedDomains::default();
    assert_eq!(
        described::<EntryStatusByCreated, CreatedRead>(entries.to_selection()),
        pinned::<StoredCreated>(
            None,
            newest("created_at"),
            tags(&[ENTRY_COVERS, ENTRY_ORIGIN, &[CreatedAt]].concat()),
        ),
        "P2"
    );
    // P3: `entry_by_status_created/1` for invocations, finished ones: the
    // lane columns too, the deprecated ones included, which the reader shows
    // as NULL in the `unknown` sentinel's lanes.
    let invocations = EntryByStatusCreatedDomains {
        stage: finished(),
        ..Default::default()
    };
    let kept = EntryByStatusCreatedKey::lanes(&[invocations.to_selection()]).count();
    assert_eq!(kept, 10);
    let lanes = {
        use InvocationStatusColumn::*;
        [Stage, EffectiveStatus, Completed, Status, CompletionResult]
    };
    assert_eq!(
        described::<EntryByStatusCreated, EntryIndexRead>(invocations.to_selection()),
        pinned::<StoredStatusCreated>(
            finished_lanes(kept),
            newest("created_at"),
            invocation_tags(&[INVOCATION_COVERS, &lanes].concat())
        ),
        "P3"
    );
    // P4: `entry_by_status_created/1` for entries, finished ones.
    let entries = EntryStatusByStatusCreatedDomains {
        stage: finished(),
        ..Default::default()
    };
    let kept = EntryByStatusCreatedKey::entry_lanes(&[entries.to_selection()]).count();
    assert_eq!(
        described::<EntryStatusByStatusCreated, StatusCreatedRead>(entries.to_selection()),
        pinned::<StoredStatusCreated>(
            finished_lanes(kept),
            newest("created_at"),
            tags(&status_covers(CreatedAt))
        ),
        "P4"
    );
    // P5: `entry_by_status_transitioned/1` for entries, finished ones, whose
    // values hold their creation time too.
    let entries = EntryStatusByStatusTransitionedDomains {
        stage: finished(),
        ..Default::default()
    };
    let kept = EntryByStatusTransitionedKey::entry_lanes(&[entries.to_selection()]).count();
    assert_eq!(
        described::<EntryStatusByStatusTransitioned, StatusTransitionedRead>(
            entries.to_selection()
        ),
        pinned::<StoredStatusTransitioned>(
            finished_lanes(kept),
            newest("transitioned_at"),
            tags(&[status_covers(TransitionedAt), vec![CreatedAt]].concat())
        ),
        "P5"
    );
    // P7: `entry_by_status_transitioned/1` for invocations, finished ones: as
    // P3, with when each entered its stage instead of when it was created.
    let invocations = EntryByStatusTransitionedDomains {
        stage: finished(),
        ..Default::default()
    };
    let kept = EntryByStatusTransitionedKey::lanes(&[invocations.to_selection()]).count();
    assert_eq!(kept, 10);
    let keys = {
        use InvocationStatusColumn::*;
        [
            Id,
            PartitionKey,
            TargetServiceName,
            TargetHandlerName,
            Scope,
            TransitionedAt,
        ]
    };
    assert_eq!(
        described::<EntryByStatusTransitioned, EntryIndexRead>(invocations.to_selection()),
        pinned::<StoredStatusTransitioned>(
            finished_lanes(kept),
            newest("transitioned_at"),
            invocation_tags(&[&keys[..], &lanes].concat())
        ),
        "P7"
    );
    // P6: the stage tables, as both of their list entries read them: by queue,
    // every stage of it, and by stage, the inbox. Never gated, read since
    // v1.8.2, in no order.
    let stage_tables = |lanes| Facts {
        index: "vqueue_stages",
        introduced: SemanticRestateVersion::new(1, 8, 2),
        gated: false,
        lanes: Some(lanes),
        order: None,
        covers: tags(STAGE_COVERS),
    };
    let queue = EntryByQueueDomains {
        vqueue_id: Domain::values([VQueueId::custom(7, "q")]),
        ..Default::default()
    };
    assert_eq!(
        described::<EntryByQueue, StageReads>(queue.to_selection()),
        stage_tables((5, Stage::VALUES.len())),
        "P6 by queue"
    );
    let inbox = EntryByQueueDomains {
        stage: Domain::values([Stage::Inbox]),
        ..Default::default()
    };
    assert_eq!(
        described::<EntryByQueue, StageReads>(inbox.to_selection()),
        stage_tables((1, Stage::VALUES.len())),
        "P6 by stage"
    );

    // What the rules read besides: the queue restricts the stage tables' first
    // field to one point and opens every stage; the inbox opens the inbox alone;
    // a creation window restricts the creation index's hour and time from below,
    // and a service its runs.
    let by_queue = describe::<EntryByQueue, StageReads>(&queue.to_selection().into());
    assert_eq!(
        by_queue.fields[0],
        FieldRestriction {
            column: Some(VqueueEntryStatusColumn::VqueueId),
            restriction: Some(Restriction::Points(1)),
        }
    );
    assert!(
        Stage::VALUES
            .iter()
            .all(|&stage| { by_queue.lanes.unwrap().opens(stage) })
    );
    let in_inbox = describe::<EntryByQueue, StageReads>(&inbox.to_selection().into())
        .lanes
        .unwrap();
    assert!(in_inbox.opens(Stage::Inbox) && !in_inbox.opens(Stage::Finished));
    let since = EntryStatusByCreatedDomains {
        created_at: Domain::comparison(
            datafusion::logical_expr::Operator::GtEq,
            restate_types::time::MillisSinceEpoch::new(1_744_010_000_000),
        ),
        target_service_name: Domain::values(["Utils".into()]),
        ..Default::default()
    };
    let window = Some(Restriction::Range {
        lower: true,
        upper: false,
    });
    assert_eq!(
        describe::<EntryStatusByCreated, CreatedRead>(&since.to_selection().into()).fields,
        [
            FieldRestriction {
                column: Some(CreatedAt),
                restriction: window,
            },
            FieldRestriction {
                column: Some(TargetServiceName),
                restriction: Some(Restriction::Points(1)),
            },
            FieldRestriction {
                column: Some(CreatedAt),
                restriction: window,
            },
        ]
    );
}

/// A reader's capabilities bound what a description states, whatever storage
/// holds: a reader that always fetches covers nothing, though the keys and
/// values hold the service, the handler and the creation time; a reader that
/// doesn't merge gets no order. On the invocations' status index, only a reader
/// that shows NULL in the `unknown` sentinel's lanes rebuilds the deprecated
/// `status` and `completion_result`, whose values there are the stored ones.
#[test]
fn capabilities_bound_what_a_description_states() {
    /// Answers from the keys alone and merges nothing.
    struct KeysOnly;
    impl<V: ViewBinding> ViewReader<V> for KeysOnly {
        const MERGES: bool = false;
        const KEYS_ONLY: bool = true;
        const DROPS_ROWS: bool = false;
    }
    /// Always fetches the record.
    struct Fetches;
    impl<V: ViewBinding> ViewReader<V> for Fetches {
        const MERGES: bool = true;
        const KEYS_ONLY: bool = false;
        const DROPS_ROWS: bool = true;
    }

    let tags = |description: Description<_>| {
        let mut covers: Vec<_> = description
            .covers
            .iter()
            .map(|&column| InvocationStatus::tag(column))
            .collect();
        covers.sort_unstable();
        (description.order.is_some(), covers, description.drops_rows)
    };
    let fetches = tags(describe::<EntryByCreated, Fetches>(&Selection::All.into()));
    assert_eq!(fetches, (true, vec![], true));
    let keys_only = tags(describe::<EntryByCreated, KeysOnly>(&Selection::All.into()));
    assert_eq!(
        keys_only,
        (
            false,
            invocation_tags(&[INVOCATION_COVERS, INVOCATION_ORIGIN].concat()),
            false
        )
    );
    // On the status index, the deprecated `status` and `completion_result` show
    // any of several values in the sentinel's lanes: rebuilt from a lane only
    // by the invocations' reader, which shows NULL there. `completed` shows
    // one in every lane. Never `canonical_id`.
    let (_, by_status, _) = tags(describe::<EntryByStatusCreated, KeysOnly>(
        &Selection::All.into(),
    ));
    let (_, real, _) = tags(describe::<EntryByStatusCreated, EntryIndexRead>(
        &Selection::All.into(),
    ));
    let lanes = {
        use InvocationStatusColumn::*;
        [Stage, EffectiveStatus, Completed]
    };
    assert_eq!(
        by_status,
        invocation_tags(&[INVOCATION_COVERS, &lanes].concat())
    );
    let deprecated = [
        InvocationStatusColumn::Status,
        InvocationStatusColumn::CompletionResult,
    ];
    assert_eq!(
        real,
        invocation_tags(&[INVOCATION_COVERS, &lanes, &deprecated].concat())
    );
    assert!(!real.contains(&"canonical_id"));
}
