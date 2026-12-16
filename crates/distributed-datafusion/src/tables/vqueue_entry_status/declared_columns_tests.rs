// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The columns the views of `sys_vqueue_entry_status` claim from an index, as
//! this crate's row writers write them: from the index records a read takes,
//! against the rows of the entry statuses those records name.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use tokio_util::sync::CancellationToken;

use restate_partition_store::invocation_status_table::{EntryIndexExecution, EntryIndexPath};
use restate_partition_store::vqueue_table::test_changes::Change;
use restate_partition_store::vqueue_table::{
    CreatedRead, EntryKeyRecords, EntryKeyRow, EntryKeyScan, EntryStatusKeys, EntryStatusScan,
    EntryStatusTargetRecords, EntryStatusTargetScan, StageReads, StageRowRecords, StageRowScan,
    StatusCreatedRead, StatusTransitionedRead, TargetFields,
};
use restate_partition_store::{PartitionStore, PartitionStoreManager, ReadSnapshot};
use restate_rocksdb::RocksDbManager;
use restate_storage_query_api::SelectionSchema;
use restate_storage_query_api::scan::{CursorScan, CursorStep, ReadCursor, ReadDirection};
use restate_storage_query_api::schema::index::{IndexView, Stored};
use restate_storage_query_api::selection::Selection;
use restate_storage_query_api::selection::domain::Domain;
use restate_storage_query_api::tables::index::{
    EntryByQueue, EntryStatusByCreated, EntryStatusByStatusCreated, EntryStatusByStatusTransitioned,
};
use restate_storage_query_api::tables::vqueue_entry_status::{
    VqueueEntryStatus, VqueueEntryStatusColumn,
};
use restate_types::config::Configuration;
use restate_types::identifiers::{BaseEntryId, PartitionId};
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;

use crate::access::describe;

use super::row::{
    EntryPlace, EntryState, append_entry_row, append_index_key_row, append_vqueue_entry_status_row,
};
use super::schema::SysVqueueEntryStatusBuilder;

/// After each kind of change, each column a view declares stored or given, as
/// the row writers write it from an index record, equals the column they write
/// from the entry status the record names: a stored column from the whole
/// record, a given one from the reference alone, which must hold it. A stored
/// column of the stage tables is written as a covered read of them writes it
/// (`append_entry_row` from the stage key and value); a given one as a
/// keys-only read of an entry index writes it (`append_index_key_row`). Every
/// column a description says a keys-only read covers ([`describe`]) equals the
/// entry status's too, written from the whole record: the stage tables', and
/// each entry index's from its keys and values, its target included, which the
/// status's row takes from the entry's queue and the creation index instead.
///
/// A status index's records show the origin only for a read that resolves it,
/// from the creation index: then it equals the entry status's.
///
/// Three wrong declarations fail: the deployment declared stored, in the
/// metadata or in the statistics, exactly at the change of the metadata alone,
/// which leaves the stage record as it was; and the deployment declared given
/// by the reference, at every change, since no reference holds it.
#[restate_core::test]
async fn declared_columns_are_written_as_the_entry_status_rows() {
    use VqueueEntryStatusColumn::Deployment;
    // The stage tables' view, wrongly declaring the deployment stored: in the
    // metadata, which a change of the metadata alone leaves behind; or in the
    // statistics, a field that holds no deployment at all.
    const METADATA_STORED: &[Stored<VqueueEntryStatusColumn>] =
        &[Stored::new("metadata", &[Deployment])];
    const STATS_SHOW_DEPLOYMENT: &[Stored<VqueueEntryStatusColumn>] =
        &[Stored::new("stats", &[Deployment])];
    // `entry_by_created/1`'s view, wrongly declaring the deployment given by
    // its reference.
    const REFERENCE_GIVES_DEPLOYMENT: &[VqueueEntryStatusColumn] = &[Deployment];

    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let mut store = manager
        .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
        .await
        .unwrap();
    let mut config = Configuration::default();
    config.common.experimental.set_indexes(true);
    store.mark_fully_migrated_to_vqueues().await;
    store
        .verify_and_run_migrations(CancellationToken::new(), &config)
        .await
        .unwrap();

    // What a keys-only read of each view covers, by its description.
    let stage_covers = describe::<EntryByQueue, StageReads>(&Selection::All.into()).covers;
    let created_covers =
        describe::<EntryStatusByCreated, CreatedRead>(&Selection::All.into()).covers;
    let status_covers =
        describe::<EntryStatusByStatusCreated, StatusCreatedRead>(&Selection::All.into()).covers;
    let transition_covers =
        describe::<EntryStatusByStatusTransitioned, StatusTransitionedRead>(&Selection::All.into())
            .covers;

    let mut results = Vec::new();
    for change in Change::ALL {
        change.apply(&mut store).await;
        let records = Records::read(&store);
        assert!(!records.created.is_empty(), "{change:?}");

        let stage_tables = records.check(
            &records.stages,
            <EntryByQueue as IndexView>::STORED,
            <EntryByQueue as IndexView>::GIVES,
            &stage_covers,
        );
        let created = records.check(
            &records.created,
            <EntryStatusByCreated as IndexView>::STORED,
            <EntryStatusByCreated as IndexView>::GIVES,
            &created_covers,
        );
        let by_status = records.check(
            &records.by_status,
            <EntryStatusByStatusCreated as IndexView>::STORED,
            <EntryStatusByStatusCreated as IndexView>::GIVES,
            &status_covers,
        );
        let by_transition = records.check(
            &records.by_transition,
            <EntryStatusByStatusTransitioned as IndexView>::STORED,
            <EntryStatusByStatusTransitioned as IndexView>::GIVES,
            &transition_covers,
        );
        assert_eq!(
            (stage_tables, created, by_status, by_transition),
            (Ok(()), Ok(()), Ok(()), Ok(())),
            "{change:?}"
        );
        // A status index holds no origin: a read that shows it looks each
        // entry's up in the creation index, and shows its entry's; a read
        // that doesn't show it looks nothing up, and shows none.
        let origin = {
            use VqueueEntryStatusColumn::*;
            [TargetServiceKey, InvokedByServiceName, LimitKey]
        };
        assert_eq!(
            (
                records.check(&records.by_status, &[], &[], &origin),
                records.check(&records.by_transition, &[], &[], &origin),
            ),
            (Ok(()), Ok(())),
            "{change:?}"
        );
        let shown = |records: &[Record], column: &str| {
            records
                .iter()
                .filter(|record| record.whole[column] != "NULL")
                .count()
        };
        assert_eq!(
            [
                shown(&records.by_status, "invoked_by_service_name"),
                shown(&records.by_status_targets, "invoked_by_service_name"),
                shown(&records.by_status_targets, "target_service_key"),
                shown(&records.by_status_targets, "target_service_name"),
            ],
            [1, 0, 0, records.by_status_targets.len()],
            "{change:?}"
        );
        // The transition index's values hold the creation time, which a read
        // for no target decodes as well, and a read that doesn't ask for it
        // leaves out.
        let times = {
            use VqueueEntryStatusColumn::*;
            [CreatedAt, TransitionedAt]
        };
        assert_eq!(
            (
                records.check(&records.by_transition_times, &[], &[], &times),
                shown(&records.by_transition_keys, "created_at"),
                shown(&records.by_transition_keys, "transitioned_at"),
            ),
            (Ok(()), 0, records.by_transition_keys.len()),
            "{change:?}"
        );

        let wrong = [
            records.check(&records.stages, METADATA_STORED, &[], &[]),
            records.check(&records.stages, STATS_SHOW_DEPLOYMENT, &[], &[]),
            records.check(&records.created, &[], REFERENCE_GIVES_DEPLOYMENT, &[]),
        ];
        let [metadata, stats, given] = &wrong;
        if change == Change::MetadataOnly {
            for (error, field) in [(metadata, "metadata"), (stats, "stats")] {
                let error = error.as_ref().unwrap_err();
                assert!(
                    error.ends_with(&format!(
                        "deployment, declared stored in {field}, is NULL in the record \
                         and dp_pinned in its entry status"
                    )),
                    "{error}"
                );
            }
        }
        let error = given.as_ref().unwrap_err();
        assert!(
            error.ends_with(
                "deployment is declared given by the reference, but the reference doesn't hold it"
            ),
            "{error}"
        );
        // Which wrong declarations pass.
        results.push((change, wrong.map(|check| check.is_ok())));
    }
    assert_eq!(
        results,
        [
            (Change::Create, [true, true, false]),
            (Change::StageAndStatus, [true, true, false]),
            (Change::MetadataOnly, [false, false, false]),
            (Change::Finish, [true, true, false]),
            (Change::Delete, [true, true, false]),
        ]
    );
}

/// A row as the row writers write it, every column projected: each column's
/// value by its SQL name, `NULL` where the writer left it unset.
type Row = HashMap<&'static str, String>;

/// One index record: the entry status it names, its row written from the whole
/// record, and its row written from its reference alone.
struct Record {
    id: BaseEntryId,
    whole: Row,
    reference: Row,
}

/// The rows of the entry statuses, and of the records of the stage tables and
/// the three entry indexes, as a read takes them on one snapshot.
struct Records {
    statuses: HashMap<BaseEntryId, Row>,
    stages: Vec<Record>,
    created: Vec<Record>,
    by_status: Vec<Record>,
    by_transition: Vec<Record>,
    /// `by_status` read for the target alone, without the origin.
    by_status_targets: Vec<Record>,
    /// `by_transition` read for no target, with the creation time, and
    /// without it.
    by_transition_times: Vec<Record>,
    by_transition_keys: Vec<Record>,
}

impl Records {
    fn read(store: &PartitionStore) -> Self {
        let (snapshot, _completed) = store.query_read(CancellationToken::new()).unwrap();
        let statuses = Arc::new(EntryStatusKeys::prepare(&Selection::All, &Domain::all()).unwrap());

        // The statuses, each with its target as a read without an entry index
        // resolves it: so each index's targets are checked against it.
        let mut rows = HashMap::new();
        let mut cursor = <ReadSnapshot as CursorScan<EntryStatusTargetRecords>>::scan_cursor(
            &snapshot,
            Arc::new(EntryStatusTargetScan {
                scan: EntryStatusScan::Keys(Arc::clone(&statuses)),
                fields: TargetFields::WithOrigin,
            }),
        )
        .unwrap();
        while step(&mut cursor) {
            let (id, header, target) = cursor.current().unwrap();
            rows.insert(
                id,
                written(|builder| {
                    append_vqueue_entry_status_row(builder, &id, &header, Some(target))
                }),
            );
        }

        // The stage records, as a covered read of the stage tables takes them.
        let mut stages = Vec::new();
        let mut cursor = <ReadSnapshot as CursorScan<StageRowRecords>>::scan_cursor(
            &snapshot,
            Arc::new(StageRowScan {
                reads: Arc::new(StageReads::prepare(&Selection::All).unwrap()),
                values: true,
            }),
        )
        .unwrap();
        while step(&mut cursor) {
            let (id, row) = cursor.current().unwrap();
            let value = row.value.as_ref().expect("the read decodes each value");
            let place = EntryPlace {
                qid: &row.qid,
                stage: row.stage,
                has_lock: row.has_lock,
                next_run_at: row.run_at,
                seq: row.seq,
            };
            let state = EntryState {
                status: value.status,
                metadata: &value.metadata,
                stats: &value.stats,
            };
            stages.push(Record {
                id,
                whole: written(|builder| {
                    append_entry_row(builder, &id, &place, Some(&state), None)
                }),
                reference: alone(EntryKeyRow {
                    id: id.canonicalize(row.seq),
                    lane: None,
                    created_at: None,
                    transitioned_at: None,
                    target: None,
                }),
            });
        }

        // The keys of each entry index, with their targets, as a keys-only read
        // of every column takes them.
        let fallback = || Arc::clone(&statuses);
        let forward = ReadDirection::Forward;
        let created = index_keys(&snapshot, |execution| EntryKeyScan::Created {
            read: Arc::new(CreatedRead::prepare(&Selection::All, forward).unwrap()),
            fallback: fallback(),
            execution,
            targets: TargetFields::WithOrigin,
        });
        let by_status = index_keys(&snapshot, |execution| EntryKeyScan::StatusCreated {
            read: Arc::new(StatusCreatedRead::prepare(&Selection::All.into(), forward).unwrap()),
            fallback: fallback(),
            execution,
            targets: TargetFields::WithOrigin,
        });
        let by_transition_with = |targets, created_at| {
            index_keys(&snapshot, |execution| EntryKeyScan::StatusTransitioned {
                read: Arc::new(
                    StatusTransitionedRead::prepare(&Selection::All.into(), forward).unwrap(),
                ),
                fallback: fallback(),
                execution,
                targets,
                created_at,
            })
        };
        let by_transition = by_transition_with(TargetFields::WithOrigin, true);
        let by_transition_times = by_transition_with(TargetFields::None, true);
        let by_transition_keys = by_transition_with(TargetFields::None, false);
        let by_status_targets = index_keys(&snapshot, |execution| EntryKeyScan::StatusCreated {
            read: Arc::new(StatusCreatedRead::prepare(&Selection::All.into(), forward).unwrap()),
            fallback: fallback(),
            execution,
            targets: TargetFields::Handler,
        });
        Self {
            statuses: rows,
            stages,
            created,
            by_status,
            by_transition,
            by_status_targets,
            by_transition_times,
            by_transition_keys,
        }
    }

    /// Each of `records` names an entry status, one record per status, and
    /// shows what the status's row shows: each column `stored` names in its
    /// whole record, each column `gives` names in its reference alone, which
    /// holds it, and each of `covers` in its whole record.
    fn check(
        &self,
        records: &[Record],
        stored: &[Stored<VqueueEntryStatusColumn>],
        gives: &[VqueueEntryStatusColumn],
        covers: &[VqueueEntryStatusColumn],
    ) -> Result<(), String> {
        if records.len() != self.statuses.len() {
            return Err(format!(
                "{} records for {} entry statuses",
                records.len(),
                self.statuses.len()
            ));
        }
        for Record {
            id,
            whole,
            reference,
        } in records
        {
            let status = self
                .statuses
                .get(id)
                .ok_or_else(|| format!("{id}: a record without an entry status"))?;
            let declared_stored = stored.iter().flat_map(|&Stored { field, shows }| {
                let declared = format!("declared stored in {field}");
                shows
                    .iter()
                    .map(move |&column| (column, whole, declared.clone(), "the record"))
            });
            let declared_given = gives.iter().map(|&column| {
                (
                    column,
                    reference,
                    "declared given by the reference".to_owned(),
                    "the reference",
                )
            });
            let covered = covers
                .iter()
                .map(|&column| (column, whole, "covered".to_owned(), "the record"));
            for (column, shown, declared, source) in
                declared_stored.chain(declared_given).chain(covered)
            {
                let name = VqueueEntryStatus::sql_name(column).expect("a SQL column");
                let (shown, expected) = (&shown[name], &status[name]);
                if source == "the reference" && shown == "NULL" {
                    return Err(format!(
                        "{id}: {name} is {declared}, but the reference doesn't hold it"
                    ));
                }
                if shown != expected {
                    return Err(format!(
                        "{id}: {name}, {declared}, is {shown} in {source} and {expected} in \
                         its entry status"
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The keys a keys-only read of an entry index takes, through the index, not
/// a scan of the statuses, each with its rows.
fn index_keys(
    snapshot: &ReadSnapshot,
    scan: impl FnOnce(Arc<EntryIndexExecution>) -> EntryKeyScan,
) -> Vec<Record> {
    let path = Arc::new(Mutex::new(None));
    let chosen = Arc::clone(&path);
    let execution = EntryIndexExecution::new(
        Box::new(()),
        move |taken| *chosen.lock().unwrap() = Some(taken),
        |_, _| {},
    );
    let mut cursor = <ReadSnapshot as CursorScan<EntryKeyRecords>>::scan_cursor(
        snapshot,
        Arc::new(scan(Arc::new(execution))),
    )
    .unwrap();
    let mut records = Vec::new();
    while step(&mut cursor) {
        let key = cursor.current().unwrap();
        records.push(Record {
            id: key.id.to_base_entry_id(),
            whole: written(|builder| append_index_key_row(builder, &key)),
            reference: alone(key),
        });
    }
    let path = *path.lock().unwrap();
    assert!(
        matches!(path, Some(EntryIndexPath::Index { .. })),
        "{path:?}"
    );
    records
}

/// The row of a keys-only read of an entry index, from a key's reference
/// alone.
fn alone(key: EntryKeyRow) -> Row {
    let reference = EntryKeyRow {
        id: key.id,
        lane: None,
        created_at: None,
        transitioned_at: None,
        target: None,
    };
    written(|builder| append_index_key_row(builder, &reference))
}

/// The one row `write` writes, every column projected.
fn written(write: impl FnOnce(&mut SysVqueueEntryStatusBuilder)) -> Row {
    let schema = VqueueEntryStatus::arrow_schema();
    let mut builder = SysVqueueEntryStatusBuilder::new(Arc::clone(&schema));
    write(&mut builder);
    let batch = builder.finish().unwrap();
    assert_eq!(batch.num_rows(), 1);
    schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            let shown = if column.is_null(0) {
                "NULL".to_owned()
            } else {
                array_value_to_string(column, 0).unwrap()
            };
            (sql_name(field.name()), shown)
        })
        .collect()
}

/// `name`, as the schema's static SQL name.
fn sql_name(name: &str) -> &'static str {
    VqueueEntryStatus::COLUMNS
        .iter()
        .find_map(|&column| VqueueEntryStatus::sql_name(column).filter(|sql| *sql == name))
        .expect("a column of the schema")
}

/// Advances `cursor` to its next record; false once it is done.
fn step<T: restate_storage_query_api::scan::Table>(cursor: &mut impl ReadCursor<T>) -> bool {
    loop {
        match cursor.advance().unwrap() {
            CursorStep::Record => return true,
            CursorStep::Skipped => {}
            CursorStep::Done => return false,
        }
    }
}
