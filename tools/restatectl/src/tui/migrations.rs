// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The rich output of the partition stores' migrations: progress bars, a tile per replica, and
//! the tables of the jobs and the registries.

use std::collections::HashMap;

use chrono::{DateTime, Local, TimeDelta, Utc};
use itertools::Itertools;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Widget;

use restate_memory::ByteCount;

use super::theme::{self, AMBER, BLUE, GREEN, MUTED, RED, Rgb, TRACK};
use super::widgets::RichTable;
use crate::observe::migrations::{DefinitionGroup, JobGroup, JobState, Spread};
use crate::observe::short_duration;
use crate::observe::sql::{MigrationJobRow, RegistryRow};

/// The left part of a cell, in eighths.
const EIGHTHS: [&str; 8] = ["", "▏", "▎", "▍", "▌", "▋", "▊", "▉"];

/// A bar `width` cells wide, filled from the left with `parts`, each a share of the whole in
/// its color, on a track; to the eighth of a cell. Drawn with foreground colors, so that a
/// highlighted row keeps it.
pub fn bar(parts: &[(f64, Rgb)], width: u16) -> Line<'static> {
    let eighths = usize::from(width) * 8;
    let mut ends = Vec::with_capacity(parts.len());
    let mut sum = 0.0;
    for (share, color) in parts {
        sum += share.clamp(0.0, 1.0);
        ends.push(((sum.min(1.0) * eighths as f64).round() as usize, *color));
    }
    let color_at = |at: usize| {
        ends.iter()
            .find(|(end, _)| at < *end)
            .map_or(TRACK, |(_, color)| *color)
    };
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut push = |text: &str, style: Style| match spans.last_mut() {
        Some(last) if last.style == style => last.content.to_mut().push_str(text),
        _ => spans.push(Span::styled(text.to_owned(), style)),
    };
    for cell in 0..usize::from(width) {
        let start = cell * 8;
        let left = color_at(start);
        let filled = (1..8).take_while(|at| color_at(start + at) == left).count() + 1;
        if filled == 8 {
            push("█", theme::fg(left));
        } else {
            push(
                EIGHTHS[filled],
                theme::fg(left).bg(theme::rgb(color_at(start + 7))),
            );
        }
    }
    Line::from(spans)
}

/// The bar of a group of jobs: the completed ones, then the others' share of the work.
pub fn group_bar(group: &JobGroup, width: u16) -> Line<'static> {
    let (completed, partial) = group.shares();
    let partial_color = match group.state() {
        JobState::Failing => RED,
        JobState::Blocked => AMBER,
        _ => BLUE,
    };
    bar(&[(completed, GREEN), (partial, partial_color)], width)
}

pub fn state_color(state: JobState) -> Rgb {
    match state {
        JobState::Failing => RED,
        JobState::Blocked => AMBER,
        JobState::Running | JobState::Waiting => BLUE,
        JobState::Completed => GREEN,
        JobState::Pending | JobState::Cancelled => MUTED,
    }
}

pub fn state_span(state: JobState) -> Span<'static> {
    let glyph = match state {
        JobState::Failing => "✗",
        JobState::Blocked => "▲",
        JobState::Running => "▶",
        JobState::Waiting => "◷",
        JobState::Pending => "○",
        JobState::Completed => "●",
        JobState::Cancelled => "–",
    };
    let style = theme::fg(state_color(state));
    let style = if matches!(state, JobState::Failing) {
        style.add_modifier(Modifier::BOLD)
    } else {
        style
    };
    Span::styled(format!("{glyph} {}", state.label()), style)
}

/// A progress in percent, rounded down so that 100% means done.
pub fn percent(value: f64) -> String {
    if value > 0.0 && value < 1.0 {
        format!("{:.1}%", (value * 10.0).floor() / 10.0)
    } else {
        format!("{:.0}%", value.floor())
    }
}

/// A progress in percent as [`percent`] shows it, marked `~` when it's approximate: from a walk's
/// position in the key space.
pub fn approx_percent(value: f64, approximate: bool) -> String {
    if approximate {
        format!("~{}", percent(value))
    } else {
        percent(value)
    }
}

/// An ETA as [`eta_text`] shows it, marked `~` when it's approximate.
pub fn approx_eta(eta: Option<DateTime<Utc>>, now: DateTime<Utc>, approximate: bool) -> String {
    match eta {
        Some(_) if approximate => format!("~{}", eta_text(eta, now)),
        _ => eta_text(eta, now),
    }
}

/// A job's progress, `-` while unknown.
pub fn job_percent(job: &MigrationJobRow) -> String {
    if job.has_progress() {
        approx_percent(job.percent(), job.is_approximate())
    } else {
        "-".to_owned()
    }
}

/// The rows a job's walk examines per second: `12k/s`.
pub fn rate_text(job: &MigrationJobRow) -> String {
    job.estimate
        .as_ref()
        .and_then(|e| e.rows_per_second)
        .map_or_else(
            || "-".to_owned(),
            |rate| format!("{}/s", count(rate.round() as u64)),
        )
}

/// When `eta` is, local time, and how far away: `17:59 in 2h55m`.
pub fn eta_text(eta: Option<DateTime<Utc>>, now: DateTime<Utc>) -> String {
    let Some(eta) = eta else {
        return "-".to_owned();
    };
    let local: DateTime<Local> = eta.into();
    let secs = (eta - now).num_seconds();
    let when = if (eta - now).num_hours() >= 20 {
        local.format("%b %d %H:%M")
    } else {
        local.format("%H:%M")
    };
    if secs <= 0 {
        format!("{when} due")
    } else {
        format!("{when} in {}", short_duration(secs))
    }
}

pub fn duration(d: TimeDelta) -> String {
    short_duration(d.num_seconds())
}

/// How long something took, or `… so far` while it runs.
fn took(d: Option<TimeDelta>, finished: bool) -> Span<'static> {
    match d {
        None => span("-", theme::muted()),
        Some(d) if finished => Span::raw(duration(d)),
        Some(d) => span(format!("{} so far", duration(d)), theme::fg(BLUE)),
    }
}

/// The median of some durations, and the largest when it's apart: `8m, max 47m`.
pub fn spread_text<T>(spread: &Spread<T>) -> String {
    if spread.max - spread.median < TimeDelta::seconds(1) {
        duration(spread.median)
    } else {
        format!("{}, max {}", duration(spread.median), duration(spread.max))
    }
}

/// When `at` was, local time, and how long ago: `15:03, 1h12m ago`.
pub fn when_text(at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> String {
    let Some(at) = at else {
        return "-".to_owned();
    };
    let local: DateTime<Local> = at.into();
    format!(
        "{}, {} ago",
        local.format("%H:%M:%S"),
        short_duration((now - at).num_seconds())
    )
}

pub fn count(n: u64) -> String {
    match n {
        n if n >= 10_000_000 => format!("{:.0}M", n as f64 / 1e6),
        n if n >= 1_000_000 => format!("{:.1}M", n as f64 / 1e6),
        n if n >= 10_000 => format!("{:.0}k", n as f64 / 1e3),
        n if n >= 1_000 => format!("{:.1}k", n as f64 / 1e3),
        n => n.to_string(),
    }
}

fn span(text: impl Into<String>, style: Style) -> Span<'static> {
    Span::styled(text.into(), style)
}

fn muted(text: impl Into<String>) -> Line<'static> {
    Line::from(span(text, theme::muted()))
}

/// One summary line of all jobs: how many in each state, and the overall bar and ETA.
pub fn jobs_title(all: &JobGroup) -> Vec<Span<'static>> {
    let mut spans = vec![
        span("Migration jobs", theme::bold()),
        span(
            format!("  {} on {} replicas", all.jobs.len(), all.replicas()),
            theme::muted(),
        ),
    ];
    for state in [
        JobState::Failing,
        JobState::Blocked,
        JobState::Running,
        JobState::Waiting,
        JobState::Pending,
        JobState::Completed,
    ] {
        let n = all.count(state);
        if n > 0 {
            spans.push(span(" · ", theme::muted()));
            spans.push(span(
                format!("{n} {}", state.label()),
                theme::fg(state_color(state)),
            ));
        }
    }
    spans
}

/// A row per definition's jobs, with a bar of their progress `bar_width` wide.
pub fn job_groups_table(
    groups: &[&JobGroup],
    all: &JobGroup,
    now: DateTime<Utc>,
    bar_width: u16,
) -> RichTable {
    let rows = groups
        .iter()
        .map(|group| {
            let blocked = group
                .blocked()
                .into_iter()
                .map(|(reason, n)| format!("{n} {reason}"))
                .join(", ");
            let failing = group.count(JobState::Failing);
            vec![
                Line::from(span(group.name.to_owned(), theme::bold())),
                muted(group.kind.to_owned()),
                Line::from(state_span(group.state())),
                Line::from(format!(
                    "{}/{}",
                    group.count(JobState::Completed),
                    group.jobs.len()
                )),
                group_bar(group, bar_width),
                Line::from(span(
                    approx_percent(group.percent(), group.is_approximate()),
                    theme::bold(),
                )),
                Line::from(match group.finished_at() {
                    Some(at) => span(
                        format!("done {} ago", short_duration((now - at).num_seconds())),
                        theme::fg(GREEN),
                    ),
                    None => Span::raw(approx_eta(
                        group.last_eta().map(|(_, eta)| eta),
                        now,
                        group.is_approximate(),
                    )),
                }),
                Line::from(took(group.elapsed(now), group.finished_at().is_some())),
                Line::from(count(group.rows_changed())),
                Line::from(match (group.failures(), failing) {
                    (0, _) => span("0", theme::muted()),
                    (n, 0) => Span::raw(n.to_string()),
                    (n, failing) => span(
                        format!("{n} ({failing} failing)"),
                        theme::fg(RED).add_modifier(Modifier::BOLD),
                    ),
                }),
                Line::from(span(
                    if blocked.is_empty() {
                        "-".to_owned()
                    } else {
                        blocked
                    },
                    theme::fg(AMBER),
                )),
            ]
        })
        .collect();
    RichTable {
        title: jobs_title(all),
        header: vec![
            "DEFINITION",
            "KIND",
            "STATE",
            "DONE",
            "PROGRESS",
            "",
            "ETA",
            "DURATION",
            "ROWS",
            "FAILURES",
            "BLOCKED",
        ],
        right: vec![3, 5, 7, 8, 9],
        rows,
        legend: Some(Line::from(vec![
            span("█", theme::fg(GREEN)),
            span(" completed jobs  ", theme::muted()),
            span("█", theme::fg(BLUE)),
            span(
                " the others' share of the work · ~: from the walk's position in the key space, \
                 without a completed copy of the partition to compare rows with, or rows walked \
                 yet · DURATION: from the first job's start to the last one's end · ROWS: rows \
                 changed in one copy of the data · FAILURES: failed attempts on all replicas, of \
                 the walk it may share with other definitions",
                theme::muted(),
            ),
        ])),
        sorted: None,
    }
}

/// A row per job.
pub fn jobs_table(jobs: &[&MigrationJobRow], now: DateTime<Utc>, bar_width: u16) -> RichTable {
    let rows = jobs
        .iter()
        .map(|job| {
            let state = job.state();
            let note = match (&job.blocked_by, &job.last_error) {
                (_, Some(error)) => span(
                    error.lines().next().unwrap_or_default().to_owned(),
                    theme::fg(RED),
                ),
                (Some(reason), None) => span(reason.clone(), theme::fg(AMBER)),
                (None, None) => span("", Style::new()),
            };
            vec![
                Line::from(job.partition_id.to_string()),
                Line::from(span(
                    job.plain_node_id.clone(),
                    job.node().map_or_else(Style::new, theme::node_style),
                )),
                Line::from(job.name.clone()),
                muted(
                    job.walk
                        .map_or_else(|| "-".to_owned(), |walk| walk.to_string()),
                ),
                Line::from(state_span(state)),
                bar(&[(job.percent() / 100.0, state_color(state))], bar_width),
                Line::from(job_percent(job)),
                Line::from(match job.finished_at {
                    Some(at) if state.is_finished() => {
                        format!("done {} ago", short_duration((now - at).num_seconds()))
                    }
                    _ => approx_eta(job.eta_estimate(), now, job.is_approximate()),
                }),
                Line::from(took(job.elapsed(now), state.is_finished())),
                Line::from(job.passes.to_string()),
                Line::from(rate_text(job)),
                Line::from(count(job.rows_changed)),
                Line::from(if job.failures == 0 {
                    span("0", theme::muted())
                } else {
                    Span::raw(job.failures.to_string())
                }),
                Line::from(note),
            ]
        })
        .collect();
    RichTable {
        title: vec![
            span("Jobs", theme::bold()),
            span(format!("  {}", jobs.len()), theme::muted()),
        ],
        header: vec![
            "PARTITION",
            "NODE",
            "DEFINITION",
            "WALK",
            "STATE",
            "PROGRESS",
            "",
            "ETA",
            "DURATION",
            "PASSES",
            "RATE",
            "ROWS",
            "FAILURES",
            "",
        ],
        right: vec![0, 3, 6, 8, 9, 10, 11, 12],
        rows,
        legend: None,
        sorted: None,
    }
}

fn registry_status_color(status: &str) -> Rgb {
    match status {
        "complete" => GREEN,
        "backfilling" | "in_progress" => BLUE,
        _ => MUTED,
    }
}

/// The bar of a definition across the replicas that list it live: complete, then backfilling or
/// in progress; grey when only dropped entries are left.
pub fn definition_bar(group: &DefinitionGroup, width: u16) -> Line<'static> {
    let live = group.live().count();
    if live == 0 {
        return bar(&[(1.0, MUTED)], width);
    }
    let share = |status: &str| group.count(status) as f64 / live as f64;
    bar(
        &[
            (share("complete"), GREEN),
            (share("backfilling") + share("in_progress"), BLUE),
        ],
        width,
    )
}

/// The registries' title; `hidden` are the dropped entries left out, how many and their size.
pub fn registry_title(
    groups: &[&DefinitionGroup],
    registries: usize,
    hidden: (usize, u64),
) -> Vec<Span<'static>> {
    let per_copy: u64 = groups.iter().map(|g| g.size_per_copy()).sum();
    let on_disk: u64 = groups.iter().map(|g| g.size_on_disk(None)).sum();
    let dropped: u64 = groups.iter().map(|g| g.size_on_disk(Some("dropped"))).sum();
    let mut spans = vec![
        span("Registries", theme::bold()),
        span(
            format!(
                "  {registries} replicas · {} definition{} · ~{} per copy, ~{} on disk",
                groups.len(),
                if groups.len() == 1 { "" } else { "s" },
                ByteCount::from(per_copy),
                ByteCount::from(on_disk)
            ),
            theme::muted(),
        ),
    ];
    if dropped > 0 {
        spans.push(span(
            format!(
                " · ~{} dropped on disk, until compacted",
                ByteCount::from(dropped)
            ),
            theme::muted(),
        ));
    }
    if hidden.0 > 0 {
        spans.push(span(
            format!(
                " · {} dropped entries hidden (~{} on disk)",
                hidden.0,
                ByteCount::from(hidden.1)
            ),
            theme::muted(),
        ));
    }
    spans
}

/// A row per definition in the registries, with a column of its dropped entries when `dropped`;
/// `hidden` are the dropped entries left out.
pub fn definitions_table(
    groups: &[&DefinitionGroup],
    registries: usize,
    bar_width: u16,
    now: DateTime<Utc>,
    dropped: bool,
    hidden: (usize, u64),
) -> RichTable {
    let rows = groups
        .iter()
        .map(|group| {
            let number = |status: &str, color: Rgb| match group.count(status) {
                0 => span("0", theme::muted()),
                n => span(n.to_string(), theme::fg(color)),
            };
            let in_progress = if group.kind == "migration" {
                "in_progress"
            } else {
                "backfilling"
            };
            let mut build_time = Vec::new();
            if let Some(spread) = group.build_times() {
                build_time.push(Span::raw(spread_text(&spread)));
            }
            if let Some(building) = group.building_for(now) {
                if !build_time.is_empty() {
                    build_time.push(span(" · ", theme::muted()));
                }
                build_time.push(span(
                    format!("{} so far", duration(building)),
                    theme::fg(BLUE),
                ));
            }
            let mut row = vec![
                Line::from(span(group.definition.to_owned(), theme::bold())),
                muted(group.kind.to_owned()),
                definition_bar(group, bar_width),
                Line::from(number("complete", GREEN)),
                Line::from(number(in_progress, BLUE)),
            ];
            if dropped {
                row.push(Line::from(number("dropped", MUTED)));
            }
            row.extend([
                if build_time.is_empty() {
                    muted("-")
                } else {
                    Line::from(build_time)
                },
                Line::from(match group.size_per_copy() {
                    0 if group.kind == "migration" => "-".to_owned(),
                    size => format!("~{}", ByteCount::from(size)),
                }),
                muted(group.versions().join(", ")),
            ]);
            row
        })
        .collect();
    let mut header = vec!["DEFINITION", "KIND", "REPLICAS", "COMPLETE", "BUILDING"];
    if dropped {
        header.push("DROPPED");
    }
    header.extend(["BUILD TIME", "SIZE/COPY", "REGISTERED BY"]);
    let right = if dropped {
        vec![3, 4, 5, 7]
    } else {
        vec![3, 4, 6]
    };
    RichTable {
        title: registry_title(groups, registries, hidden),
        header,
        right,
        rows,
        legend: Some(Line::from(vec![
            span("█", theme::fg(GREEN)),
            span(" complete  ", theme::muted()),
            span("█", theme::fg(BLUE)),
            span(
                " backfilling or in progress, of the replicas listing it live",
                theme::muted(),
            ),
            span(
                " · BUILD TIME: registration to completion on a replica, the median and the \
                 slowest · SIZE/COPY: RocksDB's estimate of one copy, the average of the \
                 replicas'",
                theme::muted(),
            ),
        ])),
        sorted: None,
    }
}

/// A row per registry entry, with when and why it was dropped when `dropped`.
pub fn entries_table(entries: &[&RegistryRow], now: DateTime<Utc>, dropped: bool) -> RichTable {
    let rows = entries
        .iter()
        .map(|e| {
            let node = e.plain_node_id.parse().ok();
            let mut row = vec![
                Line::from(e.partition_id.to_string()),
                Line::from(span(
                    e.plain_node_id.clone(),
                    node.map_or_else(Style::new, theme::node_style),
                )),
                Line::from(e.definition.clone()),
                muted(e.kind.clone()),
                Line::from(e.id.to_string()),
                Line::from(span(
                    e.status.clone(),
                    theme::fg(registry_status_color(&e.status)),
                )),
                muted(crate::render::ago(e.registered_at, now)),
                muted(crate::render::ago(e.completed_at, now)),
                Line::from(match e.building_for(now) {
                    Some(d) => took(Some(d), false),
                    None => took(e.build_time(), true),
                }),
            ];
            if dropped {
                row.push(Line::from(match (&e.dropped_at, &e.drop_reason) {
                    (Some(at), reason) => format!(
                        "{} ago{}",
                        short_duration((now - *at).num_seconds()),
                        reason
                            .as_ref()
                            .map(|r| format!(" ({r})"))
                            .unwrap_or_default()
                    ),
                    _ => "-".to_owned(),
                }));
            }
            row.push(Line::from(e.approx_size_bytes.map_or_else(
                || "-".to_owned(),
                |b| format!("~{}", ByteCount::from(b)),
            )));
            row
        })
        .collect();
    RichTable {
        title: vec![
            span("Registry entries", theme::bold()),
            span(format!("  {}", entries.len()), theme::muted()),
        ],
        header: vec![
            "PARTITION",
            "NODE",
            "DEFINITION",
            "KIND",
            "ID",
            "STATUS",
            "REGISTERED",
            "COMPLETED",
            "BUILD TIME",
        ]
        .into_iter()
        .chain(dropped.then_some("DROPPED"))
        .chain(["SIZE"])
        .collect(),
        right: if dropped {
            vec![0, 4, 8, 10]
        } else {
            vec![0, 4, 8, 9]
        },
        rows,
        legend: Some(muted(
            "REGISTERED, COMPLETED: how long ago · BUILD TIME: from registration to completion",
        )),
        sorted: None,
    }
}

/// A tile: a label and a value on a bar filled `fill` of its width in `color`.
pub struct Tile {
    pub label: String,
    pub value: String,
    pub fill: f64,
    pub color: Rgb,
}

/// Tiles in rows, as many to a row as fit.
pub struct Tiles {
    pub tiles: Vec<Tile>,
}

impl Tiles {
    const WIDTH: u16 = 16;
    const GAP: u16 = 1;

    fn per_row(width: u16) -> usize {
        usize::from(((width + Self::GAP) / (Self::WIDTH + Self::GAP)).max(1))
    }

    pub fn height(&self, width: u16) -> u16 {
        self.tiles.len().div_ceil(Self::per_row(width)) as u16
    }

    /// A tile per job: its partition and node, filled as far as it is.
    pub fn of_jobs(jobs: &[&MigrationJobRow]) -> Self {
        let tiles = jobs
            .iter()
            .map(|job| {
                let state = job.state();
                let value = match state {
                    JobState::Completed => "✓".to_owned(),
                    JobState::Cancelled => "–".to_owned(),
                    JobState::Failing => format!("✗{}", job.consecutive_failures),
                    JobState::Pending => "…".to_owned(),
                    _ => job_percent(job),
                };
                Tile {
                    label: format!("P{} {}", job.partition_id, job.plain_node_id),
                    value,
                    fill: match state {
                        JobState::Failing => 1.0,
                        _ => job.percent() / 100.0,
                    },
                    color: state_color(state),
                }
            })
            .collect();
        Self { tiles }
    }

    /// A tile per registry entry: its partition and node, in its status's color; one still
    /// being built is filled as far as its job in `jobs` is, when it's there.
    pub fn of_entries(entries: &[&RegistryRow], jobs: &[MigrationJobRow]) -> Self {
        let jobs: HashMap<_, _> = jobs
            .iter()
            .map(|j| ((j.partition_id, j.plain_node_id.as_str(), j.job_id), j))
            .collect();
        let tiles = entries
            .iter()
            .map(|e| {
                let job = e
                    .job_id
                    .and_then(|id| jobs.get(&(e.partition_id, e.plain_node_id.as_str(), id)));
                let (value, fill) = match (e.status.as_str(), job) {
                    ("complete", _) => ("✓".to_owned(), 1.0),
                    ("dropped", _) => ("✗".to_owned(), 0.0),
                    (_, Some(job)) => (job_percent(job), job.percent() / 100.0),
                    (_, None) => ("…".to_owned(), 0.0),
                };
                Tile {
                    label: format!("P{} {}", e.partition_id, e.plain_node_id),
                    value,
                    fill,
                    color: registry_status_color(&e.status),
                }
            })
            .collect();
        Self { tiles }
    }
}

impl Widget for Tiles {
    /// Tiles of one line where they need it all, else taller ones: the label over a bar, with a
    /// line between rows.
    fn render(self, area: Rect, buf: &mut Buffer) {
        let per_row = Self::per_row(area.width);
        let rows = self.tiles.len().div_ceil(per_row) as u16;
        let tall = rows > 0 && rows * 3 <= area.height + 1;
        let text = theme::rgb((0xe6, 0xed, 0xf3));
        let dim_text = theme::rgb((0xc9, 0xd1, 0xd9));
        let width = usize::from(Self::WIDTH);
        for (i, tile) in self.tiles.iter().enumerate() {
            let x = area.x + (i % per_row) as u16 * (Self::WIDTH + Self::GAP);
            let row = (i / per_row) as u16;
            let y = area.y + if tall { row * 3 } else { row };
            if y + u16::from(tall) >= area.bottom() || x + Self::WIDTH > area.right() {
                continue;
            }
            let room = width.saturating_sub(tile.value.chars().count() + 2);
            let label: String = tile.label.chars().take(room).collect();
            let content = format!(" {label:<room$}{} ", tile.value, room = room);
            let fill = tile.fill.clamp(0.0, 1.0);
            if tall {
                for (at, c) in content.chars().take(width).enumerate() {
                    buf[(x + at as u16, y)]
                        .set_char(c)
                        .set_style(theme::fg(tile.color).add_modifier(Modifier::BOLD));
                }
                let mut at = x;
                for span in bar(&[(fill, tile.color)], Self::WIDTH).spans {
                    let (next, _) = buf.set_span(at, y + 1, &span, Self::WIDTH);
                    at = next;
                }
                continue;
            }
            let filled = (fill * width as f64).round() as usize;
            for (at, c) in content.chars().take(width).enumerate() {
                let (bg, fg) = if at < filled {
                    (theme::rgb(tile.color), text)
                } else {
                    (theme::rgb(TRACK), dim_text)
                };
                buf[(x + at as u16, y)]
                    .set_char(c)
                    .set_style(Style::new().bg(bg).fg(fg).add_modifier(Modifier::BOLD));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(line: &Line) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    /// A bar is as wide as asked, fills to the eighth of a cell, and stacks its parts.
    #[test]
    fn bars_fill_to_the_eighth() {
        let half = bar(&[(0.5, GREEN)], 10);
        assert_eq!(text(&half), "██████████");
        assert_eq!(half.width(), 10);
        // 5 cells green, 5 track
        assert_eq!(half.spans.len(), 2);
        assert_eq!(text(&bar(&[(0.5, GREEN)], 1)), "▌");
        assert_eq!(text(&bar(&[(1.0 / 16.0, GREEN)], 1)), "▏");
        let stacked = bar(&[(0.25, GREEN), (0.25, BLUE)], 4);
        assert_eq!(stacked.spans.len(), 3);
        assert_eq!(stacked.width(), 4);
        // a share past the end doesn't overflow
        assert_eq!(bar(&[(0.9, GREEN), (0.9, BLUE)], 3).width(), 3);
        // 100% only when done
        assert_eq!(
            [percent(99.6), percent(100.0), percent(0.25), percent(0.0)],
            ["99%", "100%", "0.2%", "0%"]
        );
    }
}
