// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The SQL introspection reference, generated from the logical schemas.
//!
//! Every documented table is a logical schema declared with `define_schema!`:
//! its doc comment is the table's description and each column's doc comment
//! that column's description, so a table is documented where it is declared.
//! Three tables are assembled here: `sys_invocation` from the invocation status
//! and state tables it joins, `sys_vqueues`, documented in this module until
//! the view's definition moves next to it, and `sys_inbox`, the legacy inbox
//! table, which has no logical schema.
//!
//! `cargo xtask generate-table-docs` renders [`all_table_docs`] as the Markdown
//! reference, and `cargo xtask generate-cli-sql-tables` as the copy the CLI
//! embeds ([`render_cli_sql_tables`]).

use std::fmt::Write as _;

use crate::LogicalSchema;
use crate::schema::rows::TableColumn;
use crate::tables::{
    blob, deployment, invocation_state, invocation_status, journal, journal_events, locks, promise,
    rules, scheduler, service, state, user_limits, vqueue_entry_status, vqueue_meta,
};

/// The documentation of one table: its name, its description and its columns.
#[derive(Debug, Clone)]
pub struct TableDocs {
    pub name: &'static str,
    pub description: String,
    pub columns: Vec<ColumnDocs>,
}

/// The documentation of one column: its name, its type as the reference names
/// it, and its description.
#[derive(Debug, Clone)]
pub struct ColumnDocs {
    pub name: &'static str,
    pub column_type: &'static str,
    pub description: String,
}

impl From<&TableColumn> for ColumnDocs {
    fn from(column: &TableColumn) -> Self {
        Self {
            name: column.name,
            column_type: column.column_type,
            description: single_line(column.description),
        }
    }
}

/// A doc comment as one line: the macro joins the comment's lines with
/// newlines, and each line keeps the space that follows its `///`.
fn single_line(doc: &str) -> String {
    doc.replace('\n', "")
}

/// The docs of a logical table.
macro_rules! docs {
    ($table:ty) => {
        TableDocs {
            name: <$table as LogicalSchema>::NAME,
            description: single_line(<$table>::DESCRIPTION),
            columns: <$table>::COLUMN_DOCS.iter().map(ColumnDocs::from).collect(),
        }
    };
}

/// Every documented table, in the order of the reference.
pub fn all_table_docs() -> Vec<TableDocs> {
    vec![
        docs!(blob::Blob),
        docs!(deployment::Deployment),
        sys_inbox_table_docs(),
        docs!(journal::Journal),
        docs!(journal_events::JournalEvents),
        docs!(locks::Locks),
        docs!(promise::Promise),
        docs!(rules::Rules),
        docs!(scheduler::Scheduler),
        docs!(service::Service),
        docs!(state::State),
        docs!(user_limits::UserLimits),
        docs!(vqueue_entry_status::VqueueEntryStatus),
        docs!(vqueue_meta::VqueueMeta),
        sys_vqueues_table_docs(),
        sys_invocation_table_docs(),
    ]
}

/// `sys_invocation` is a view joining `sys_invocation_status` and
/// `sys_invocation_state`: its columns are theirs, in the view's order, plus
/// the combined `status`.
pub fn sys_invocation_table_docs() -> TableDocs {
    let column = |columns: &'static [TableColumn], name: &str| -> ColumnDocs {
        columns
            .iter()
            .find(|column| column.name == name)
            .map(ColumnDocs::from)
            .unwrap_or_else(|| panic!("the view's column `{name}` is not in its source table"))
    };
    let status = |name| column(invocation_status::InvocationStatus::COLUMN_DOCS, name);
    let state = |name| column(invocation_state::InvocationState::COLUMN_DOCS, name);
    let columns = vec![
        status("id"),
        // The view shows the column one release after its table did.
        ColumnDocs {
            description: status("canonical_id")
                .description
                .replace("Since v1.8.1.", "Since v1.8.2."),
            ..status("canonical_id")
        },
        status("vqueue_id"),
        status("target"),
        status("target_service_name"),
        status("target_service_key"),
        status("target_handler_name"),
        status("target_service_ty"),
        status("scope"),
        status("limit_key"),
        status("idempotency_key"),
        status("invoked_by"),
        status("invoked_by_service_name"),
        status("invoked_by_id"),
        status("invoked_by_subscription_id"),
        status("invoked_by_target"),
        status("restarted_from"),
        status("pinned_deployment_id"),
        status("pinned_service_protocol_version"),
        status("affinity_deployment_id"),
        status("affinity_policy"),
        status("trace_id"),
        status("journal_size"),
        status("journal_commands_size"),
        status("created_at"),
        status("created_using_restate_version"),
        status("modified_at"),
        status("inboxed_at"),
        status("scheduled_at"),
        status("scheduled_start_at"),
        status("running_at"),
        status("completed_at"),
        status("completion_retention"),
        status("journal_retention"),
        status("suspended_waiting_for_completions"),
        status("suspended_waiting_for_signals"),
        status("suspended_waiting_future_json"),
        state("retry_count"),
        state("last_start_at"),
        state("next_retry_at"),
        state("last_attempt_deployment_id"),
        state("last_attempt_server"),
        state("last_failure"),
        state("last_failure_error_code"),
        state("last_failure_related_entry_index"),
        state("last_failure_related_entry_name"),
        state("last_failure_related_entry_type"),
        state("last_failure_related_command_index"),
        state("last_failure_related_command_name"),
        state("last_failure_related_command_type"),
        state("last_awaiting_on_future_json"),
        ColumnDocs {
            name: "status",
            column_type: "Utf8",
            description: "Either `pending` or `scheduled` or `ready` or `running` or `paused` or \
                          `backing-off` or `suspended` or `completed`. Since v1.8.2, it follows \
                          the invocation's `effective_status`: `new` is `pending`, `yielded` is \
                          `ready`, a finished outcome is `completed`, the others keep their \
                          name. An invocation without one shows its stored status, with \
                          `inboxed` as `pending` and `invoked` as `ready`. Deprecated since \
                          v1.8.2: use `effective_status`, `stage` and `completed`."
                .to_owned(),
        },
        status("completion_result"),
        status("completion_failure"),
        status("stage"),
        status("effective_status"),
        status("completed"),
        status("transitioned_at"),
        status("completion_failure_code"),
    ];
    TableDocs {
        name: "sys_invocation",
        description: "All invocations, whatever their status. One row per invocation, with its \
                      target and caller, lifecycle timestamps, and the retry and failure details \
                      of the current attempt."
            .to_owned(),
        columns,
    }
}

/// `sys_vqueues` is a view over the vqueue stage tables; its documentation lives
/// here until the view's definition moves next to it.
pub fn sys_vqueues_table_docs() -> TableDocs {
    TableDocs {
        name: "sys_vqueues",
        description: " Entries of each vqueue, by stage. One row per entry in a vqueue stage (inbox, running, paused, suspended or finished).".to_owned(),
        columns: vec![
            ColumnDocs { name: "partition_key", column_type: "UInt64", description: " Internal column that is used for partitioning. Can be ignored.".to_owned() },
            ColumnDocs { name: "id", column_type: "Utf8", description: " The VQueue Identifier (vq_...).".to_owned() },
            ColumnDocs { name: "stage", column_type: "Utf8", description: " The stage this entry currently belongs to. Choices are 'inbox', 'running', 'paused', 'suspended', and 'finished'; NULL for a stage this version doesn't know.".to_owned() },
            ColumnDocs { name: "status", column_type: "Utf8", description: " What the entry is doing now, its effective status, which also tells its stage. In the inbox: `new`, `scheduled`, `backing-off`, `ready` or `yielded`; then `running`, `suspended` or `paused`; once finished, its outcome: `succeeded`, `failed`, `killed` or `cancelled`. NULL if this version can't tell from the stored stage and status what the entry is doing; no status name selects such an entry. Until v1.8.2, this showed the stored status, which can be `started` and doesn't tell the stage.".to_owned() },
            ColumnDocs { name: "has_lock", column_type: "Boolean", description: " Whether this entry currently holds a lock.".to_owned() },
            ColumnDocs { name: "run_at", column_type: "TimestampMillisecond", description: " The entry will be eligible to run after this timestamp. Only present for entries that are in the stage=inbox.".to_owned() },
            ColumnDocs { name: "sequence_number", column_type: "UInt64", description: " Sequence number encoded in the queue ordering key.".to_owned() },
            ColumnDocs { name: "entry_id", column_type: "Utf8", description: " Resource identifier of the entry: an invocation ID or a state mutation ID, without its sequence number. Use `canonical_id` to distinguish incarnations of the same resource.".to_owned() },
            ColumnDocs { name: "entry_kind", column_type: "Utf8", description: " Entry kind (`invocation` or `state-mutation`); NULL for a kind this version doesn't know.".to_owned() },
            ColumnDocs { name: "created_at", column_type: "TimestampMillisecond", description: " Creation timestamp of the entry.".to_owned() },
            ColumnDocs { name: "transitioned_at", column_type: "TimestampMillisecond", description: " Timestamp of the latest stage transition.".to_owned() },
            ColumnDocs { name: "num_attempts", column_type: "UInt32", description: " Number of times this entry has been moved to the run queue.".to_owned() },
            ColumnDocs { name: "num_errors", column_type: "UInt32", description: " Number of times this entry has yielded execution due to transient errors.".to_owned() },
            ColumnDocs { name: "num_pauses", column_type: "UInt32", description: " Number of times this entry has been moved to the paused stage.".to_owned() },
            ColumnDocs { name: "num_suspensions", column_type: "UInt32", description: " Number of times this entry has been moved to the suspended stage.".to_owned() },
            ColumnDocs { name: "num_yields", column_type: "UInt32", description: " Number of times this entry has yielded execution.".to_owned() },
            ColumnDocs { name: "first_attempt_at", column_type: "TimestampMillisecond", description: " Timestamp of the first attempt to run this entry.".to_owned() },
            ColumnDocs { name: "latest_attempt_at", column_type: "TimestampMillisecond", description: " Timestamp of the latest attempt to run this entry.".to_owned() },
            ColumnDocs { name: "first_runnable_at", column_type: "TimestampMillisecond", description: " The realistic earliest time at which this entry can run its first attempt.".to_owned() },
            ColumnDocs { name: "deployment", column_type: "Utf8", description: " If set, the entry's pinned deployment identifier.".to_owned() },
            ColumnDocs { name: "affinity_deployment", column_type: "Utf8", description: " If set, the deployment the entry has an affinity to: its invocation asked to run there and isn't pinned to a deployment yet. NULL once pinned, when `deployment` is set instead. Since v1.8.3. An entry pinned since it entered its stage can still show its affinity here, and no `deployment`, until its next stage transition; `sys_vqueue_entry_status` always shows the current one.".to_owned() },
            ColumnDocs { name: "canonical_id", column_type: "Utf8", description: " Canonical identifier of the entry: its resource ID followed by `_` and its sequence number.".to_owned() },
            ColumnDocs { name: "target_service_name", column_type: "Utf8", description: " The service the entry targets: the invoked service for an invocation, the virtual object whose state a state mutation changes. As `target_service_name` in `sys_invocation_status`. Since v1.8.2.".to_owned() },
            ColumnDocs { name: "target_handler_name", column_type: "Utf8", description: " The handler the entry invokes, for an invocation; NULL for a state mutation, which invokes none. Since v1.8.2.".to_owned() },
            ColumnDocs { name: "scope", column_type: "Utf8", description: " The scope of the entry's target: an invocation's scope, or the scope of the virtual object a state mutation changes; NULL when unscoped. Since v1.8.2.".to_owned() },
            ColumnDocs { name: "target_service_key", column_type: "Utf8", description: " The key of the virtual object or the workflow ID. Null for regular services. A state mutation shows the key of the virtual object whose state it changes. As `target_service_key` in `sys_invocation_status`. Since v1.8.2.".to_owned() },
            ColumnDocs { name: "invoked_by_service_name", column_type: "Utf8", description: " The name of the caller service, if a service invoked the entry's invocation; NULL otherwise, and for a state mutation. As `invoked_by_service_name` in `sys_invocation_status`. Since v1.8.2.".to_owned() },
            ColumnDocs { name: "limit_key", column_type: "Utf8", description: " The limit key that was used for the entry's invocation. NULL if no limit key was set, and for a state mutation. As `limit_key` in `sys_invocation_status`. Since v1.8.2.".to_owned() },
        ],
    }
}

/// `sys_inbox` is the legacy inbox table, still queryable but without a logical
/// schema; it is documented here until it gets one or is removed.
pub fn sys_inbox_table_docs() -> TableDocs {
    let column = |name, column_type, description: &str| ColumnDocs {
        name,
        column_type,
        description: description.to_owned(),
    };
    TableDocs {
        name: "sys_inbox",
        description: "Deprecated: the legacy inbox, empty since v1.8.0. Invocations queued for a \
                      Virtual Object or Workflow key are in `sys_vqueues` with \
                      `stage = 'inbox'`, counted per vqueue by `num_inbox` in `sys_vqueue_meta`."
            .to_owned(),
        columns: vec![
            column(
                "partition_key",
                "UInt64",
                "Internal column that is used for partitioning the services invocations. Can be \
                 ignored.",
            ),
            column(
                "service_name",
                "Utf8",
                "The name of the invoked virtual object/workflow.",
            ),
            column(
                "service_key",
                "Utf8",
                "The key of the virtual object/workflow.",
            ),
            column(
                "id",
                "Utf8",
                "[Invocation ID](/services/invocation/managing-invocations#invocation-id).",
            ),
            column("sequence_number", "UInt64", "Sequence number in the inbox."),
            column(
                "created_at",
                "TimestampMillisecond",
                "Timestamp indicating the start of this invocation. DEPRECATED: you should not \
                 use this field anymore, but join with the sys_invocation table",
            ),
        ],
    }
}

/// Renders the SQL introspection reference embedded in the CLI
/// (`cli/src/commands/sql_tables.rs`), regenerated with
/// `cargo xtask generate-cli-sql-tables > cli/src/commands/sql_tables.rs`.
pub fn render_cli_sql_tables() -> String {
    let tables = all_table_docs();

    let mut out = String::from(
        "// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.\n\
         // All rights reserved.\n\
         //\n\
         // Use of this software is governed by the Business Source License\n\
         // included in the LICENSE file.\n\
         //\n\
         // As of the Change Date specified in that file, in accordance with\n\
         // the Business Source License, use of this software will be governed\n\
         // by the Apache License, Version 2.0.\n\n\
         // @generated by `cargo xtask generate-cli-sql-tables`. Do not edit manually.\n\n\
         pub struct SqlColumnDoc { pub name: &'static str, pub ty: &'static str, pub description: &'static str }\n\
         pub struct SqlTableDoc { pub name: &'static str, pub description: &'static str, pub columns: &'static [SqlColumnDoc] }\n\n\
         pub static SQL_TABLES: &[SqlTableDoc] = &[\n",
    );
    for table in &tables {
        let _ = writeln!(
            out,
            "    SqlTableDoc {{ name: {:?}, description: {:?}, columns: &[",
            table.name,
            table.description.trim(),
        );
        for column in &table.columns {
            let _ = writeln!(
                out,
                "        SqlColumnDoc {{ name: {:?}, ty: {:?}, description: {:?} }},",
                column.name,
                column.column_type,
                column.description.trim(),
            );
        }
        out.push_str("    ] },\n");
    }
    out.push_str("];\n\n");

    // Condensed table list shown in `restate sql --help`.
    let names = tables
        .iter()
        .map(|table| table.name)
        .collect::<Vec<_>>()
        .join(", ");
    let help = format!(
        "Queryable introspection tables:\n  {names}\n\nRun `restate sql describe <table>` for a \
         table's columns."
    );
    let _ = writeln!(out, "pub static SQL_TABLES_HELP: &str = {help:?};");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_is_documented_once_with_single_line_docs() {
        let tables = all_table_docs();
        let mut names: Vec<_> = tables.iter().map(|table| table.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), tables.len(), "table names are unique");
        for table in &tables {
            assert!(
                !table.description.trim().is_empty(),
                "{} has a description",
                table.name
            );
            assert!(!table.description.contains('\n'));
            assert!(!table.columns.is_empty(), "{} has columns", table.name);
            let mut columns: Vec<_> = table.columns.iter().map(|column| column.name).collect();
            columns.sort_unstable();
            columns.dedup();
            assert_eq!(
                columns.len(),
                table.columns.len(),
                "{} column names are unique",
                table.name
            );
            for column in &table.columns {
                assert!(
                    !column.description.contains('\n'),
                    "{}.{}",
                    table.name,
                    column.name
                );
                assert!(
                    !column.column_type.contains("Large"),
                    "{}.{}: reference type names",
                    table.name,
                    column.name
                );
            }
        }
        // The CLI copy names every table in its help text.
        let rendered = render_cli_sql_tables();
        let help = rendered
            .lines()
            .find(|line| line.starts_with("pub static SQL_TABLES_HELP"))
            .expect("help line");
        for table in &tables {
            assert!(help.contains(table.name), "{} is in the help", table.name);
        }
    }
}
