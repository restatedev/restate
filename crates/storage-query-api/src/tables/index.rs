// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_storage_api::vqueue_table::Stage;
use restate_types::identifiers::CanonicalEntryId;
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::VQueueId;

use super::{invocation_status, vqueue_entry_status};
use crate::schema::index::lane;

crate::define_schema! {
    /// Vqueue stage entries, the scheduler's per-stage queues, as an index of entry
    /// status. Only key-derived columns: current status, metadata, and statistics
    /// are in `sys_vqueue_entry_status`. The physical suffix after the queue is
    /// `has_lock | next_at | sequence_number | entry_id`; the declared key order is
    /// not an SQL ordering guarantee (stage and queue bytes are not text order).
    ///
    /// Named `vqueue_stages` in `EXPLAIN` and in index work. Unlike the entry
    /// indexes below, whose names are their registry definitions, the stage
    /// tables are maintained by the scheduler and aren't a registered
    /// definition, so the name has no version.
    entry_by_queue {
        name: "vqueue_stages",
        primary: vqueue_entry_status::VqueueEntryStatus,
        row: for<'a> EntryByQueueView<'a>, append: append_entry_by_queue,
        columns {
            /// The stage holding the entry.
            stage => DataType::Utf8,
            /// The entry's queue.
            vqueue_id => DataType::Utf8,
            /// Whether the entry holds its lock. Lock holders sort first in a queue.
            has_lock => DataType::Boolean,
            /// The entry's next run time, at second precision.
            next_at => TimestampMillisecond,
            /// Sequence number in the queue ordering key.
            sequence_number => DataType::UInt64,
            /// The complete indexed entry incarnation.
            canonical_id => DataType::Utf8,
            /// Resource ID without its sequence suffix.
            entry_id => DataType::Utf8,
            /// Partition key of the entry's queue.
            partition_key => DataType::UInt64,
        }
        // Each stage has its own table, told apart by its key kind: the stage is
        // no field. These follow the key kind and the queue's partition key.
        key {
            vqueue_id       => asc,  // the queue ID after its partition key
            has_lock        => desc, // lock holders first
            next_at         => asc,
            sequence_number => asc,
            entry_id        => asc,
        }
        // The stage is the lane: a table per stage, each showing its own.
        key kind => lanes { stage => lane::stage },
        // No field holds it: storage assembles it from the queue's partition key,
        // the sequence number and the entry ID.
        reference: canonical_id gives {
            partition_key, entry_id, canonical_id, sequence_number, entry_kind,
        },
        // Exact copies only: the scheduler rewrites the status and the statistics
        // with every stage change, but not the metadata when only the metadata
        // changes.
        stored {
            status => status,
            stats => [
                created_at,
                transitioned_at,
                num_attempts,
                num_errors,
                num_pauses,
                num_suspensions,
                num_yields,
                first_attempt_at,
                latest_attempt_at,
                first_runnable_at,
                latest_attempt_blocked_on_invoker_concurrency,
                latest_attempt_blocked_on_throttling_rules,
                latest_attempt_blocked_on_invoker_throttling,
                latest_attempt_blocked_on_invoker_memory,
                latest_attempt_blocked_on_concurrency_rules,
                latest_attempt_blocked_on_lock,
                latest_attempt_blocked_on_deployment_concurrency,
                total_blocked_on_invoker_concurrency,
                total_blocked_on_throttling_rules,
                total_blocked_on_invoker_throttling,
                total_blocked_on_invoker_memory,
                total_blocked_on_concurrency_rules,
                total_blocked_on_lock,
                total_blocked_on_deployment_concurrency,
            ],
        }
    }
}

/// A stage-index row, decoded from the key alone.
pub struct EntryByQueueView<'a> {
    pub stage: Stage,
    pub vqueue_id: &'a VQueueId,
    pub has_lock: bool,
    pub next_at: MillisSinceEpoch,
    pub canonical_id: CanonicalEntryId,
}

fn append_entry_by_queue(builder: &mut EntryByQueueBatchBuilder, value: EntryByQueueView<'_>) {
    let mut row = builder.row();
    row.stage(value.stage.as_str());
    row.fmt_vqueue_id(value.vqueue_id);
    row.has_lock(value.has_lock);
    row.next_at(value.next_at.as_u64() as i64);
    row.sequence_number(value.canonical_id.seq().as_u64());
    row.fmt_canonical_id(value.canonical_id);
    row.fmt_entry_id(value.canonical_id.to_base_entry_id());
    row.partition_key(value.canonical_id.partition_key());
}

crate::define_schema! {
    /// Vqueue entries by creation hour and service, newest created first, each
    /// with its handler, scope, service key, caller service and limit key: the
    /// entry index `entry_by_created/1`, read instead of scanning
    /// `sys_invocation_status`. Its columns are the invocation columns they
    /// restrict. The index also holds state mutations, which have no handler
    /// and name no invocation; reads skip them. Not shown as a table.
    entry_by_created {
        name: "entry_by_created/1",
        primary: invocation_status::InvocationStatus,
        columns {
            /// The invoked service.
            #[starts_with]
            target_service_name => DataType::LargeUtf8,
            /// The invoked handler.
            #[starts_with]
            target_handler_name => DataType::LargeUtf8,
            /// The invocation's scope. Like the handler and the next three
            /// columns, each key's value holds it, so a read checks a condition
            /// on it before it fetches the invocation's status.
            #[starts_with]
            scope => DataType::Utf8,
            /// The virtual object's key or the workflow's ID.
            #[starts_with]
            target_service_key => DataType::LargeUtf8,
            /// The service of the invocation that invoked this one.
            #[starts_with]
            invoked_by_service_name => DataType::LargeUtf8,
            /// The invocation's limit key.
            #[starts_with]
            limit_key => DataType::Utf8,
            /// When the invocation was created. The index keeps its full
            /// timestamp; this column compares at millisecond precision.
            created_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id: CanonicalEntryId => DataType::Utf8,
        }
        key {
            created_hour        => bucket(created_at),
            target_service_name => asc,
            created_at          => desc,
            // A state mutation names no invocation.
            //
            // TODO(canonical_id): the reference doesn't give `canonical_id`,
            // so no read writes it from the keys alone. An invocation created
            // on a vqueue before statuses recorded `creation_seq` shows a
            // NULL `canonical_id` in `sys_invocation_status` and
            // `sys_invocation`, while its key holds one. Give it here and in
            // `entry_by_status_created` once `canonical_id` is guaranteed for
            // every invocation: a future migration that enforces the backfill
            // and proves it. Entries always show theirs.
            canonical_id        => ref gives { id, partition_key },
        }
        stored {
            handler            => target_handler_name,
            scope              => scope,
            service_key        => target_service_key,
            invoked_by_service => invoked_by_service_name,
            limit_key          => limit_key,
        }
    }
}

crate::define_schema! {
    /// Vqueue entries by stored stage and status, creation hour and service,
    /// newest created first: the entry index `entry_by_status_created/1`, read
    /// instead of scanning `sys_invocation_status` for the invocations of some
    /// stages, statuses or outcomes. Its columns are the invocation columns
    /// that restrict it: `stage`, `effective_status`, `completed`, `status` and
    /// `completion_result` select the stored stages and statuses their
    /// invocations' entries can have. The stage and status lead the key, so no
    /// column orders it as a whole; each stage and status is newest created
    /// first. The index also holds state mutations, which name no invocation;
    /// reads skip them. Not shown as a table.
    entry_by_status_created {
        name: "entry_by_status_created/1",
        primary: invocation_status::InvocationStatus,
        columns {
            /// The stage of the invocation's entry.
            stage => DataType::Utf8,
            /// What the invocation is doing now, its entry's effective status.
            effective_status => DataType::Utf8,
            /// Whether the invocation has finished.
            completed => DataType::Boolean,
            /// The invocation's status.
            status => DataType::Utf8,
            /// Whether a completed invocation succeeded or failed.
            completion_result => DataType::Utf8,
            /// The invoked service.
            #[starts_with]
            target_service_name => DataType::LargeUtf8,
            /// The invoked handler, held in each key's value.
            #[starts_with]
            target_handler_name => DataType::LargeUtf8,
            /// The invocation's scope, held in each key's value too.
            #[starts_with]
            scope => DataType::Utf8,
            /// When the invocation was created. The index keeps its full
            /// timestamp; this column compares at millisecond precision.
            created_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id: CanonicalEntryId => DataType::Utf8,
        }
        key {
            stage, status => lanes {
                stage             => lane::stage,
                effective_status  => lane::effective_status,
                completed         => lane::completed,
                status            => lane::invocation_status, // deprecated since v1.8.2
                completion_result => lane::completion_result, // deprecated since v1.8.2
            },
            created_hour        => bucket(created_at),
            target_service_name => asc,
            created_at          => desc,
            // A state mutation names no invocation. Not `canonical_id`: see
            // TODO(canonical_id) at `entry_by_created`'s reference.
            canonical_id        => ref gives { id, partition_key },
        }
        stored { handler => target_handler_name, scope => scope }
    }
}

crate::define_schema! {
    /// Vqueue entries by stored stage and status, transition hour and service,
    /// newest transitioned first: the entry index
    /// `entry_by_status_transitioned/1`, read instead of scanning
    /// `sys_invocation_status` for the invocations of some stages, statuses or
    /// outcomes in the order they entered their stage, such as the newest
    /// finished ones. Its columns are the invocation columns that restrict it,
    /// with the lanes of `entry_by_status_created/1`. Each stage and status is
    /// newest transitioned first; no column orders the index as a whole. The
    /// index also holds state mutations, which name no invocation; reads skip
    /// them. Not shown as a table.
    entry_by_status_transitioned {
        name: "entry_by_status_transitioned/1",
        primary: invocation_status::InvocationStatus,
        columns {
            /// The stage of the invocation's entry.
            stage => DataType::Utf8,
            /// What the invocation is doing now, its entry's effective status.
            effective_status => DataType::Utf8,
            /// Whether the invocation has finished.
            completed => DataType::Boolean,
            /// The invocation's status.
            status => DataType::Utf8,
            /// Whether a completed invocation succeeded or failed.
            completion_result => DataType::Utf8,
            /// The invoked service.
            #[starts_with]
            target_service_name => DataType::LargeUtf8,
            /// The invoked handler, held in each key's value.
            #[starts_with]
            target_handler_name => DataType::LargeUtf8,
            /// The invocation's scope, held in each key's value too.
            #[starts_with]
            scope => DataType::Utf8,
            /// When the invocation's entry entered its stage. The index keeps
            /// its full timestamp; this column compares at millisecond
            /// precision.
            transitioned_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id: CanonicalEntryId => DataType::Utf8,
        }
        key {
            stage, status => lanes {
                stage             => lane::stage,
                effective_status  => lane::effective_status,
                completed         => lane::completed,
                status            => lane::invocation_status, // deprecated since v1.8.2
                completion_result => lane::completion_result, // deprecated since v1.8.2
            },
            transitioned_hour   => bucket(transitioned_at),
            target_service_name => asc,
            transitioned_at     => desc,
            // A state mutation names no invocation. Not `canonical_id`: see
            // TODO(canonical_id) at `entry_by_created`'s reference.
            canonical_id        => ref gives { id, partition_key },
        }
        stored { handler => target_handler_name, scope => scope }
    }
}

crate::define_schema! {
    /// Every vqueue entry by creation hour and service, newest created first,
    /// each with its handler, scope, service key, caller service and limit
    /// key: the entry index `entry_by_created/1`, read instead of scanning
    /// `sys_vqueue_entry_status` for the newest or oldest entries, or a
    /// service's. The services split each hour into runs, so no column orders
    /// the index as a whole; a read merges an hour's runs into creation order.
    /// Not shown as a table.
    entry_status_by_created {
        name: "entry_by_created/1",
        primary: vqueue_entry_status::VqueueEntryStatus,
        columns {
            /// The service the entry targets.
            target_service_name => DataType::LargeUtf8,
            /// When the entry was created. The index keeps its full timestamp;
            /// this column compares at millisecond precision.
            created_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id => DataType::Utf8,
        }
        key {
            created_hour        => bucket(created_at),
            target_service_name => asc,
            created_at          => desc,
            canonical_id        => ref gives {
                partition_key, entry_id, canonical_id, sequence_number, entry_kind,
            },
        }
        stored {
            handler            => target_handler_name,
            scope              => scope,
            service_key        => target_service_key,
            invoked_by_service => invoked_by_service_name,
            limit_key          => limit_key,
        }
    }
}

crate::define_schema! {
    /// Vqueue entries in a known stage by stage, status, creation hour and
    /// service, newest created first, each with its handler and scope: the
    /// entry index `entry_by_status_created/1`, read instead of scanning
    /// `sys_vqueue_entry_status` for the entries of some stages and statuses.
    /// Each stage and status is newest created first; no column orders the
    /// index as a whole. Not shown as a table.
    entry_status_by_status_created {
        name: "entry_by_status_created/1",
        primary: vqueue_entry_status::VqueueEntryStatus,
        columns {
            /// The entry's stored stage.
            stage => DataType::Utf8,
            /// The entry's stored status.
            status => DataType::Utf8,
            /// The service the entry targets.
            target_service_name => DataType::LargeUtf8,
            /// When the entry was created. The index keeps its full timestamp;
            /// this column compares at millisecond precision.
            created_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id => DataType::Utf8,
        }
        key {
            stage, status => lanes {
                stage  => lane::stage,
                status => lane::effective_status, // an entry's status is its effective status
            },
            created_hour        => bucket(created_at),
            target_service_name => asc,
            created_at          => desc,
            canonical_id        => ref gives {
                partition_key, entry_id, canonical_id, sequence_number, entry_kind,
            },
        }
        stored { handler => target_handler_name, scope => scope }
    }
}

crate::define_schema! {
    /// Vqueue entries in a known stage by stage, status, transition hour and
    /// service, newest transitioned first, each with its handler, scope and
    /// creation time: the entry index `entry_by_status_transitioned/1`, read
    /// instead of scanning `sys_vqueue_entry_status` for the entries of some
    /// stages and statuses in a window of transition times, such as the newest
    /// finished of those created since a time. Each stage and status is newest
    /// transitioned first; no column orders the index as a whole. Not shown as
    /// a table.
    entry_status_by_status_transitioned {
        name: "entry_by_status_transitioned/1",
        primary: vqueue_entry_status::VqueueEntryStatus,
        columns {
            /// The entry's stored stage.
            stage => DataType::Utf8,
            /// The entry's stored status.
            status => DataType::Utf8,
            /// The service the entry targets.
            target_service_name => DataType::LargeUtf8,
            /// When the entry entered its stage. The index keeps its full
            /// timestamp; this column compares at millisecond precision.
            transitioned_at => TimestampMillisecond,
            /// The complete indexed entry incarnation.
            canonical_id => DataType::Utf8,
        }
        key {
            stage, status => lanes {
                stage  => lane::stage,
                status => lane::effective_status, // an entry's status is its effective status
            },
            transitioned_hour   => bucket(transitioned_at),
            target_service_name => asc,
            transitioned_at     => desc,
            canonical_id        => ref gives {
                partition_key, entry_id, canonical_id, sequence_number, entry_kind,
            },
        }
        // An entry's creation time never changes, and each transition rewrites
        // its key with it.
        stored { handler => target_handler_name, scope => scope, created_at => created_at }
    }
}

#[cfg(test)]
mod tests {
    use strum::VariantArray;

    use restate_storage_api::vqueue_table::Status;
    use restate_util_string::ReString;

    use super::*;
    use crate::schema::index::lane::Lane;
    use crate::schema::index::{IndexView, LaneView, Shown};
    use crate::selection::{Selection, ValuePredicate};
    use crate::{LogicalSchema, SelectionSchema};

    /// Every column of an index view has the Arrow type of the main-table column
    /// of the same name. A read checks its filter on index rows before it emits
    /// them only where both sides of a comparison have the same type, so a
    /// mismatch would silently skip that check.
    #[test]
    fn views_preserve_primary_column_arrow_types() {
        fn check<V: IndexView>() {
            for &column in V::COLUMNS {
                let name = V::tag(column);
                let primary = V::Primary::column_from_tag(name).unwrap();
                assert_eq!(
                    V::arrow_type(column),
                    V::Primary::arrow_type(primary),
                    "{} over {}: {name}",
                    V::NAME,
                    V::Primary::NAME,
                );
            }
        }

        for check in [
            check::<EntryByQueue>,
            check::<EntryByCreated>,
            check::<EntryByStatusCreated>,
            check::<EntryByStatusTransitioned>,
            check::<EntryStatusByCreated>,
            check::<EntryStatusByStatusCreated>,
            check::<EntryStatusByStatusTransitioned>,
        ] {
            check();
        }
    }

    /// The lanes, of every stored stage and status, a query on view `V` reads.
    fn read<V: LaneView>(selection: Selection<V>) -> Vec<Lane> {
        let admitted = V::admitted(&selection);
        Stage::VALUES
            .into_iter()
            .flat_map(|stage| Status::VARIANTS.iter().map(move |status| (stage, *status)))
            .filter(|lane| admitted(*lane))
            .collect()
    }

    /// The lane rule's worked example: the same question on invocations and
    /// entries reads the same lanes, and each deprecated invocation column the
    /// lanes whose rows may show the value, the sentinel's included.
    #[test]
    fn views_read_the_lanes_their_rows_can_show() {
        use EntryByStatusCreatedClause as Invocations;
        use EntryStatusByStatusCreatedClause as Entries;
        let invocations = |clause| read(Selection::<EntryByStatusCreated>::All.and(clause));
        let entries = |clause| read(Selection::<EntryStatusByStatusCreated>::All.and(clause));

        let failed = ValuePredicate::Equal("failed".parse().unwrap());
        let failed_invocations = invocations(Invocations::EffectiveStatus(failed.clone()));
        assert_eq!(failed_invocations, [(Stage::Finished, Status::Failed)]);
        assert_eq!(entries(Entries::Status(failed.clone())), failed_invocations);
        // The transition index's invocations read the same lanes.
        assert_eq!(
            read(
                Selection::<EntryByStatusTransitioned>::All
                    .and(EntryByStatusTransitionedClause::EffectiveStatus(failed))
            ),
            failed_invocations
        );

        let running = ValuePredicate::Equal(Stage::Running);
        let in_running = invocations(Invocations::Stage(running.clone()));
        assert_eq!(in_running.len(), 10);
        assert_eq!(entries(Entries::Stage(running)), in_running);

        let named = |name| ValuePredicate::Equal(ReString::from_static(name));
        // The inbox's backing-off, started and yielded, every lane of Running, and
        // the 5 inbox pairs no code path writes, which show their stored status.
        assert_eq!(invocations(Invocations::Status(named("invoked"))).len(), 18);
        let failure = ValuePredicate::Equal(Some(ReString::from_static("failure")));
        let failures = invocations(Invocations::CompletionResult(failure));
        assert_eq!(failures.len(), 9);
        assert!(!failures.contains(&(Stage::Finished, Status::Succeeded)));
        // `completed` is Finished: true reads its 10 lanes, those of the status
        // `completed` and of entries in Finished; false the other stages' 40.
        let completed = |value| invocations(Invocations::Completed(ValuePredicate::Equal(value)));
        let in_finished = entries(Entries::Stage(ValuePredicate::Equal(Stage::Finished)));
        assert_eq!(completed(true).len(), 10);
        assert_eq!(completed(true), in_finished);
        assert_eq!(
            completed(true),
            invocations(Invocations::Status(named("completed")))
        );
        let unfinished = ValuePredicate::In(vec![
            Stage::Inbox,
            Stage::Paused,
            Stage::Running,
            Stage::Suspended,
        ]);
        assert_eq!(completed(false).len(), 40);
        assert_eq!(completed(false), entries(Entries::Stage(unfinished)));

        assert_eq!(read(Selection::<EntryByStatusCreated>::All).len(), 50);
        assert!(read(Selection::<EntryStatusByStatusCreated>::Empty).is_empty());

        // `entry_by_created/1` as invocations see it: the hour leads and the
        // handler is in the value.
        let key: Vec<_> = <EntryByCreated as IndexView>::KEY
            .iter()
            .map(|field| field.tag)
            .collect();
        assert_eq!(
            key,
            [
                "created_hour",
                "target_service_name",
                "created_at",
                "canonical_id"
            ]
        );
        assert!(matches!(
            <EntryByCreated as IndexView>::KEY[0].shows,
            Shown::Bucket(EntryByCreatedColumn::CreatedAt, "created_at")
        ));
        assert_eq!(<EntryByCreated as IndexView>::STORED[0].field, "handler");
    }

    /// Each view keeps what its lanes show, for a read to rebuild a column from
    /// the lane alone: one value of the stage, the effective status and an
    /// invocation's `completed` in every lane, any of several of its deprecated
    /// `status` and `completion_result` in the sentinel's lanes. The stage
    /// tables' lane is their key kind, the stage, which no field holds.
    #[test]
    fn views_keep_what_their_lanes_show() {
        fn one_per_lane<V: LaneView>() -> Vec<(&'static str, bool)> {
            V::LANE_COLUMNS
                .iter()
                .map(|lane| (V::Primary::tag(lane.column), lane.one_per_lane()))
                .collect()
        }
        assert_eq!(
            one_per_lane::<EntryByStatusCreated>(),
            [
                ("stage", true),
                ("effective_status", true),
                ("completed", true),
                ("status", false),
                ("completion_result", false),
            ]
        );
        assert_eq!(
            one_per_lane::<EntryStatusByStatusCreated>(),
            [("stage", true), ("status", true)]
        );
        assert_eq!(one_per_lane::<EntryByQueue>(), [("stage", true)]);
        let stages = Selection::<EntryByQueue>::All.and(EntryByQueueClause::Stage(
            ValuePredicate::In(vec![Stage::Inbox, Stage::Paused]),
        ));
        let admitted = EntryByQueue::admitted(&stages);
        assert!(
            admitted((Stage::Paused, Status::Unknown)) && !admitted((Stage::Running, Status::New))
        );
    }
}
