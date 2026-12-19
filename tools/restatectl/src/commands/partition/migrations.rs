// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! `partitions migrations` and `partitions registry`: the partition stores' background jobs and
//! what their registries hold.

use std::sync::Mutex;

use chrono::{DateTime, Utc};
use cling::prelude::*;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use serde::Serialize;

use restate_cli_util::_comfy_table::{Color as CellColor, Table};
use restate_cli_util::ui::console::StyledTable;
use restate_cli_util::ui::watcher::Watch;
use restate_cli_util::{c_println, c_warn};
use restate_memory::ByteCount;
use restate_types::PlainNodeId;

use crate::commands::status::Source;
use crate::connection::ConnectionInfo;
use crate::observe::migrations::{
    Basis, DefinitionGroup, JobGroup, JobState, MigrationsView, Rates,
};
use crate::observe::sql::{self, MigrationJobRow, RegistryRow};
use crate::observe::{ClusterView, short_duration};
use crate::preview;
use crate::render::{ago, cell, cell_fg, print_json};
use crate::tui::migrations::{self as mig};
use crate::tui::views::Page;
use crate::tui::{self, Presentation, theme};

/// What both commands select and how they show it.
#[derive(Args, Collect, Clone, Debug)]
pub struct Selection {
    /// Definitions to show, e.g. "service_stats/1", or "service_stats" for any version; all by
    /// default
    definitions: Vec<String>,
    /// Only show the replicas on this node, e.g. "N1"
    #[arg(long)]
    node: Option<PlainNodeId>,
    /// Only show what hasn't finished on every replica
    #[arg(long, short)]
    unfinished: bool,
    /// Show a row per replica
    #[arg(long, short)]
    replicas: bool,
    #[clap(flatten)]
    source: Source,
    #[clap(flatten)]
    watch: Watch,
}

impl Selection {
    fn selects(&self, definition: &str) -> bool {
        self.definitions.is_empty()
            || self.definitions.iter().any(|d| {
                definition == d
                    || definition
                        .strip_prefix(d.as_str())
                        .is_some_and(|rest| rest.starts_with('/'))
            })
    }

    fn on_node(&self, node: &str) -> bool {
        self.node
            .is_none_or(|wanted| node.parse::<PlainNodeId>().ok() == Some(wanted))
    }

    /// Whether the dashboard can show it: it shows every definition and replica.
    fn fits_dashboard(&self) -> bool {
        self.definitions.is_empty() && self.node.is_none() && !self.replicas
    }

    /// The status with `table`, one of [`sql::MIGRATIONS`], read besides, and the warnings about
    /// the nodes whose rows of it are missing.
    async fn view(
        &self,
        connection: &ConnectionInfo,
        table: &str,
    ) -> anyhow::Result<(ClusterView, MigrationsView, Vec<String>)> {
        let mut view = self.source.view_with(connection, &[table]).await?;
        let Some(migrations) = view.migrations.take() else {
            if self.source.is_file() {
                anyhow::bail!(
                    "the file has no migration jobs or registries: it's from an older restatectl"
                );
            }
            anyhow::bail!(
                "can't read {}: {}",
                sql::label(table),
                view.warnings.join("; ")
            );
        };
        let incomplete = format!("{} incomplete:", sql::label(table));
        let warnings = view
            .warnings
            .iter()
            .filter(|w| w.starts_with(&incomplete))
            .cloned()
            .collect();
        Ok((view, migrations, warnings))
    }

    async fn run<F, Fut>(
        &self,
        connection: &ConnectionInfo,
        tab: tui::dashboard::Tab,
        show: F,
    ) -> anyhow::Result<()>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = anyhow::Result<()>>,
    {
        if self.watch.is_enabled() && self.fits_dashboard() && tui::can_run_dashboard() {
            return tui::dashboard::run(
                self.source.feed(connection)?,
                tui::dashboard::Options {
                    tab,
                    interval: self.watch.interval(),
                    unhealthy_only: self.unfinished,
                    partition_sort: tui::dashboard::PartitionSort::Partition,
                },
            )
            .await;
        }
        if self.source.is_file() {
            return show().await;
        }
        self.watch
            .run(|| async {
                connection.reset().await;
                show().await
            })
            .await
    }
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "list_migrations")]
#[command(after_long_help = MIGRATIONS_HELP)]
pub struct MigrationsOpts {
    #[clap(flatten)]
    selection: Selection,
}

const MIGRATIONS_HELP: &str = "\
Each replica of a partition builds its indexes and statistics, and runs one-time migrations, in \
background jobs of its own. A row per definition shows how many of its jobs completed, a bar of \
the work done (green: completed jobs, blue: the others' share; amber when some are held back, red \
when some fail), and when the last one should end. With --replicas, a row per job. Both copies of \
a partition walk about the same rows: once one copy completed a job, another copy's progress is \
the rows its pass walked out of that copy's, and its ETA the rows left at the rate it walks them \
(RATE with --replicas: since its pass started, or over the last five minutes with -w; a walk \
held back that long takes its ETA from the rate since its pass started). Without a completed \
copy, past a job's first pass, or before its pass walked a row, both come from how far the pass \
is through its replica's key range, marked ~: off by hours where rows crowd the keys of a few \
objects. Either way only the job's status says it completed. A replica keeps a finished job for \
worker.storage.finished-migration-jobs-retention; of an index dropped and registered again, only \
the latest job counts. ROWS counts the rows its jobs changed in one copy of the data (the \
replica furthest along in each partition), FAILURES the failed attempts on all replicas. The \
indexes created together on a replica share one walk of its data (WALK with --replicas: the \
walk a job runs in, or ran in last), whose rows and failures each of their jobs reports; the \
totals count each walk once. -w opens the dashboard's migrations \
view.";

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "list_registry")]
#[command(after_long_help = REGISTRY_HELP)]
pub struct RegistryOpts {
    #[clap(flatten)]
    selection: Selection,
    /// Also show the dropped entries, kept for
    /// worker.storage.finished-migration-jobs-retention after they were dropped
    #[arg(long)]
    dropped: bool,
}

const REGISTRY_HELP: &str = "\
Each partition replica's registry lists the indexes and statistics it maintains, and its one-time \
migrations. A row per definition shows on how many replicas it's complete (queries read an index \
only there), being built, or dropped, and RocksDB's estimate of the storage it takes: SIZE/COPY \
for one copy of the data (in each partition, the average of its replicas), ON DISK for all \
replicas together. A dropped entry stays listed for \
worker.storage.finished-migration-jobs-retention, and its keys take space until compaction \
removes them; --dropped shows them. BUILD TIME is how long an entry took from \
its registration to its completion on a replica: the median and the slowest. With --replicas, a \
row per entry. -w opens the dashboard's registry \
view.";

async fn list_migrations(connection: &ConnectionInfo, opts: &MigrationsOpts) -> anyhow::Result<()> {
    preview::require("partitions migrations")?;
    let selection = &opts.selection;
    let rates = Mutex::new(Rates::default());
    selection
        .run(connection, tui::dashboard::Tab::Migrations, || {
            show_migrations(connection, selection, &rates)
        })
        .await
}

async fn list_registry(connection: &ConnectionInfo, opts: &RegistryOpts) -> anyhow::Result<()> {
    preview::require("partitions registry")?;
    let selection = &opts.selection;
    selection
        .run(connection, tui::dashboard::Tab::Registry, || {
            show_registry(connection, selection, opts.dropped)
        })
        .await
}

/// Shows the jobs; `rates` keeps the rows they walked across the refreshes of a watch.
async fn show_migrations(
    connection: &ConnectionInfo,
    selection: &Selection,
    rates: &Mutex<Rates>,
) -> anyhow::Result<()> {
    let (view, mut migrations, warnings) = selection.view(connection, "migration_jobs").await?;
    let now = view.captured_at;
    {
        let mut rates = rates.lock().expect("not poisoned");
        rates.record(&migrations, now);
        migrations.estimate(now, Some(&rates));
    }
    let rows = migrations
        .jobs
        .as_ref()
        .map_err(|err| anyhow::anyhow!("can't read the migration jobs: {err}"))?;
    let rows: Vec<MigrationJobRow> = rows
        .iter()
        .filter(|j| selection.selects(&j.name) && selection.on_node(&j.plain_node_id))
        .cloned()
        .collect();
    let groups: Vec<JobGroup> = JobGroup::all(&rows)
        .into_iter()
        .filter(|g| !selection.unfinished || !g.state().is_finished())
        .collect();
    let all = JobGroup::merged(&groups);

    match Presentation::current() {
        Presentation::Json => {
            #[derive(Serialize)]
            struct Definition<'a> {
                name: &'a str,
                kind: &'a str,
                state: JobState,
                jobs: usize,
                completed: usize,
                percent: f64,
                eta: Option<DateTime<Utc>>,
                /// `keys` when some unfinished job's progress and ETA come from its walk's
                /// position in the key space, else `rows`
                basis: Basis,
                finished_at: Option<DateTime<Utc>>,
                /// from the first job's start to the last one's end, or until now
                elapsed_seconds: Option<i64>,
                /// in one copy of the data: the replica furthest along in each partition
                rows_changed: u64,
                /// failed attempts on all replicas; a walk shared by several definitions
                /// reports its failures on each
                failures: u32,
                failing: usize,
                blocked: usize,
            }
            #[derive(Serialize)]
            struct Report<'a> {
                captured_at: DateTime<Utc>,
                percent: f64,
                eta: Option<DateTime<Utc>>,
                basis: Basis,
                /// partition replicas with jobs
                replicas: usize,
                /// source rows walked in one copy of the data, each walk once
                rows_walked: u64,
                /// failed attempts of all walks on all replicas, each walk's once
                failures: u32,
                definitions: Vec<Definition<'a>>,
                /// each replica's latest job per definition
                jobs: Vec<&'a MigrationJobRow>,
                /// the nodes whose jobs are missing, and why
                #[serde(skip_serializing_if = "Vec::is_empty")]
                warnings: Vec<String>,
            }
            return print_json(&Report {
                captured_at: now,
                percent: all.percent(),
                eta: all.last_eta().map(|(_, eta)| eta),
                basis: basis(&all),
                replicas: all.replicas(),
                rows_walked: all.rows_walked(),
                failures: all.failures(),
                definitions: groups
                    .iter()
                    .map(|g| Definition {
                        name: g.name,
                        kind: g.kind,
                        state: g.state(),
                        jobs: g.jobs.len(),
                        completed: g.count(JobState::Completed),
                        percent: g.percent(),
                        eta: g.last_eta().map(|(_, eta)| eta),
                        basis: basis(g),
                        finished_at: g.finished_at(),
                        elapsed_seconds: g.elapsed(now).map(|d| d.num_seconds()),
                        rows_changed: g.rows_changed(),
                        failures: g.failures(),
                        failing: g.count(JobState::Failing),
                        blocked: g.count(JobState::Blocked),
                    })
                    .collect(),
                jobs: all.jobs.clone(),
                warnings,
            });
        }
        _ if all.jobs.is_empty() => {
            c_println!(" No migration jobs match.");
        }
        Presentation::Rich => {
            let width = tui::width();
            let mut page = Page::new(width);
            page.add(overall(&all, now, width), width, 2);
            let refs: Vec<&JobGroup> = groups.iter().collect();
            page.table(mig::job_groups_table(&refs, &all, now, 30));
            if selection.replicas {
                page.table(mig::jobs_table(&all.jobs, now, 20));
            }
            page.print();
        }
        Presentation::Plain => {
            let mut table = Table::new_styled();
            table.set_styled_header(vec![
                "DEFINITION",
                "KIND",
                "STATE",
                "DONE",
                "PROGRESS",
                "ETA",
                "DURATION",
                "ROWS",
                "FAILURES",
                "BLOCKED",
            ]);
            for g in &groups {
                table.add_row(vec![
                    cell(g.name),
                    cell(g.kind),
                    state_cell(g.state()),
                    cell(format!("{}/{}", g.count(JobState::Completed), g.jobs.len())),
                    cell(mig::approx_percent(g.percent(), g.is_approximate())),
                    cell(match g.finished_at() {
                        Some(at) => {
                            format!("done {} ago", short_duration((now - at).num_seconds()))
                        }
                        None => mig::approx_eta(
                            g.last_eta().map(|(_, eta)| eta),
                            now,
                            g.is_approximate(),
                        ),
                    }),
                    cell(duration_text(g.elapsed(now), g.finished_at().is_some())),
                    cell(g.rows_changed()),
                    cell(g.failures()),
                    cell(
                        g.blocked()
                            .iter()
                            .map(|(reason, n)| format!("{n} {reason}"))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                ]);
            }
            c_println!("{table}");
            if selection.replicas {
                let mut table = Table::new_styled();
                table.set_styled_header(vec![
                    "PARTITION",
                    "NODE",
                    "DEFINITION",
                    "WALK",
                    "STATE",
                    "PROGRESS",
                    "ETA",
                    "DURATION",
                    "PASSES",
                    "RATE",
                    "ROWS",
                    "FAILURES",
                    "BLOCKED",
                    "LAST ERROR",
                ]);
                for j in &all.jobs {
                    table.add_row(vec![
                        cell(j.partition_id),
                        cell(&j.plain_node_id),
                        cell(&j.name),
                        cell(
                            j.walk
                                .map_or_else(|| "-".to_owned(), |walk| walk.to_string()),
                        ),
                        state_cell(j.state()),
                        cell(mig::job_percent(j)),
                        cell(mig::approx_eta(j.eta_estimate(), now, j.is_approximate())),
                        cell(duration_text(j.elapsed(now), j.state().is_finished())),
                        cell(j.passes),
                        cell(mig::rate_text(j)),
                        cell(j.rows_changed),
                        cell(j.failures),
                        cell(j.blocked_by.as_deref().unwrap_or("-")),
                        cell(j.last_error.as_deref().unwrap_or("-")),
                    ]);
                }
                c_println!("{table}");
            }
        }
    }
    warn_incomplete(&warnings);
    Ok(())
}

/// What `group`'s progress and last ETA come from.
fn basis(group: &JobGroup) -> Basis {
    if group.is_approximate() {
        Basis::Keys
    } else {
        Basis::Rows
    }
}

/// Warns that what's shown misses the replicas of the nodes in `warnings`.
fn warn_incomplete(warnings: &[String]) {
    if !warnings.is_empty() {
        c_warn!("Some nodes' replicas are missing:\n{}", warnings.join("\n"));
    }
}

/// All jobs on one bar, with the ETA of the last.
fn overall(all: &JobGroup, now: DateTime<Utc>, width: u16) -> Paragraph<'static> {
    let pct = mig::approx_percent(all.percent(), all.is_approximate());
    let bar_width = width.saturating_sub(pct.len() as u16 + 4).min(100);
    let mut bar = Line::from(Span::raw(" "));
    bar.spans.extend(mig::group_bar(all, bar_width).spans);
    bar.spans
        .push(Span::styled(format!("  {pct}"), theme::bold()));
    let eta = match (all.finished_at(), all.last_eta()) {
        (Some(at), _) => format!(" all done {} ago", short_duration((now - at).num_seconds())),
        (None, Some((job, at))) => format!(
            " ETA {} · last to finish: {} on partition {} {}",
            mig::approx_eta(Some(at), now, all.is_approximate()),
            job.name,
            job.partition_id,
            job.plain_node_id
        ),
        (None, None) => " ETA unknown yet".to_owned(),
    };
    let eta = match all.elapsed(now) {
        Some(d) if all.finished_at().is_some() => format!("{eta} · took {}", mig::duration(d)),
        Some(d) => format!("{eta} · running for {}", mig::duration(d)),
        None => eta,
    };
    Paragraph::new(vec![bar, Line::styled(eta, theme::muted())])
}

/// How long something took, or `… so far` while it runs.
fn duration_text(d: Option<chrono::TimeDelta>, finished: bool) -> String {
    match d {
        None => "-".to_owned(),
        Some(d) if finished => mig::duration(d),
        Some(d) => format!("{} so far", mig::duration(d)),
    }
}

fn state_cell(state: JobState) -> restate_cli_util::_comfy_table::Cell {
    let color = match state {
        JobState::Failing => CellColor::Red,
        JobState::Blocked => CellColor::Yellow,
        JobState::Completed => CellColor::Green,
        JobState::Running | JobState::Waiting => CellColor::Blue,
        JobState::Pending | JobState::Cancelled => CellColor::Grey,
    };
    cell_fg(state.label(), color)
}

async fn show_registry(
    connection: &ConnectionInfo,
    selection: &Selection,
    dropped: bool,
) -> anyhow::Result<()> {
    let (view, migrations, warnings) = selection.view(connection, "registry").await?;
    let now = view.captured_at;
    let rows = migrations
        .registry
        .as_ref()
        .map_err(|err| anyhow::anyhow!("can't read the registries: {err}"))?;
    let rows: Vec<RegistryRow> = rows
        .iter()
        .filter(|r| r.kind == "registry" || selection.selects(&r.definition))
        .filter(|r| selection.on_node(&r.plain_node_id))
        .cloned()
        .collect();
    let registries = rows.iter().filter(|r| r.kind == "registry").count();
    let hidden = if dropped {
        (0, 0)
    } else {
        rows.iter()
            .filter(|r| r.status == "dropped")
            .fold((0, 0), |(n, size), r| {
                (n + 1, size + r.approx_size_bytes.unwrap_or_default())
            })
    };
    let groups: Vec<DefinitionGroup> = DefinitionGroup::all(&rows, dropped)
        .into_iter()
        .filter(|g| !selection.unfinished || !g.is_complete())
        .collect();

    match Presentation::current() {
        Presentation::Json => {
            #[derive(Serialize)]
            struct Definition<'a> {
                definition: &'a str,
                kind: &'a str,
                complete: usize,
                backfilling: usize,
                in_progress: usize,
                dropped: usize,
                /// RocksDB's estimate of one copy: in each partition, its replicas' average
                approx_bytes_per_copy: u64,
                /// RocksDB's estimate of all the replicas together
                approx_bytes_on_disk: u64,
                dropped_approx_bytes_on_disk: u64,
                /// from registration to completion on a replica
                build_seconds_median: Option<i64>,
                build_seconds_max: Option<i64>,
                /// how long the entry building the longest has been at it
                building_seconds: Option<i64>,
            }
            #[derive(Serialize)]
            struct Report<'a> {
                captured_at: DateTime<Utc>,
                /// replicas with a registry
                registries: usize,
                definitions: Vec<Definition<'a>>,
                entries: Vec<&'a RegistryRow>,
                /// the nodes whose entries are missing, and why
                #[serde(skip_serializing_if = "Vec::is_empty")]
                warnings: Vec<String>,
            }
            return print_json(&Report {
                captured_at: now,
                registries,
                definitions: groups
                    .iter()
                    .map(|g| Definition {
                        definition: g.definition,
                        kind: g.kind,
                        complete: g.count("complete"),
                        backfilling: g.count("backfilling"),
                        in_progress: g.count("in_progress"),
                        dropped: g.count("dropped"),
                        approx_bytes_per_copy: g.size_per_copy(),
                        approx_bytes_on_disk: g.size_on_disk(None),
                        dropped_approx_bytes_on_disk: g.size_on_disk(Some("dropped")),
                        build_seconds_median: g.build_times().map(|t| t.median.num_seconds()),
                        build_seconds_max: g.build_times().map(|t| t.max.num_seconds()),
                        building_seconds: g.building_for(now).map(|d| d.num_seconds()),
                    })
                    .collect(),
                entries: groups
                    .iter()
                    .flat_map(|g| g.entries.iter().copied())
                    .collect(),
                warnings,
            });
        }
        _ if groups.is_empty() => {
            c_println!(" No registry entries match ({registries} replicas have a registry).");
        }
        Presentation::Rich => {
            let mut page = Page::new(tui::width());
            let refs: Vec<&DefinitionGroup> = groups.iter().collect();
            page.table(mig::definitions_table(
                &refs, registries, 30, now, dropped, hidden,
            ));
            if selection.replicas {
                let entries: Vec<&RegistryRow> = groups
                    .iter()
                    .flat_map(|g| g.entries.iter().copied())
                    .collect();
                page.table(mig::entries_table(&entries, now, dropped));
            }
            page.print();
        }
        Presentation::Plain => {
            let mut table = Table::new_styled();
            let mut header = vec!["DEFINITION", "KIND", "COMPLETE", "BUILDING"];
            if dropped {
                header.push("DROPPED");
            }
            header.extend(["BUILD TIME", "SIZE/COPY", "ON DISK"]);
            if dropped {
                header.push("DROPPED ON DISK");
            }
            table.set_styled_header(header);
            for g in &groups {
                // migrations keep no data of their own
                let size = |bytes: u64| match bytes {
                    0 if g.kind == "migration" => cell("-"),
                    bytes => cell(ByteCount::from(bytes)),
                };
                let mut row = vec![
                    cell(g.definition),
                    cell(g.kind),
                    cell(g.count("complete")),
                    cell(g.count("backfilling") + g.count("in_progress")),
                ];
                if dropped {
                    row.push(cell(g.count("dropped")));
                }
                row.extend([
                    cell(
                        g.build_times()
                            .map_or_else(|| "-".to_owned(), |t| mig::spread_text(&t)),
                    ),
                    size(g.size_per_copy()),
                    size(g.size_on_disk(None)),
                ]);
                if dropped {
                    row.push(cell(ByteCount::from(g.size_on_disk(Some("dropped")))));
                }
                table.add_row(row);
            }
            c_println!("{table}");
            if hidden.0 > 0 {
                c_println!(
                    " {} dropped entries hidden ({} on disk); --dropped shows them",
                    hidden.0,
                    ByteCount::from(hidden.1)
                );
            }
            if selection.replicas {
                let mut table = Table::new_styled();
                table.set_styled_header(vec![
                    "PARTITION",
                    "NODE",
                    "DEFINITION",
                    "KIND",
                    "ID",
                    "STATUS",
                    "REGISTERED",
                    "COMPLETED",
                    "BUILD TIME",
                    "DROPPED",
                    "SIZE",
                ]);
                for e in groups.iter().flat_map(|g| g.entries.iter()) {
                    table.add_row(vec![
                        cell(e.partition_id),
                        cell(&e.plain_node_id),
                        cell(&e.definition),
                        cell(&e.kind),
                        cell(e.id),
                        cell(&e.status),
                        cell(ago(e.registered_at, now)),
                        cell(ago(e.completed_at, now)),
                        cell(match (e.build_time(), e.building_for(now)) {
                            (Some(d), _) => mig::duration(d),
                            (None, Some(d)) => format!("{} so far", mig::duration(d)),
                            (None, None) => "-".to_owned(),
                        }),
                        cell(match (&e.dropped_at, &e.drop_reason) {
                            (Some(at), Some(reason)) => {
                                format!("{} ({reason})", ago(Some(*at), now))
                            }
                            (Some(at), None) => ago(Some(*at), now),
                            _ => "-".to_owned(),
                        }),
                        cell(
                            e.approx_size_bytes
                                .map_or_else(|| "-".to_owned(), |b| ByteCount::from(b).to_string()),
                        ),
                    ]);
                }
                c_println!("{table}");
            }
        }
    }
    warn_incomplete(&warnings);
    Ok(())
}
