// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The live dashboard of watch mode: the cluster refreshed in the background, views to switch
//! between, a detail pane for the selected partition, log or node, and rates over time.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{self, AtomicBool};
use std::time::{Duration, Instant};

use crossterm::event::{
    self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent,
    MouseEventKind,
};
use itertools::Itertools;
use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Layout, Margin, Position, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Clear, Paragraph, Sparkline, TableState, Tabs, Wrap};
use tokio::sync::{Notify, mpsc};

use restate_memory::ByteCount;
use restate_types::PlainNodeId;

use super::migrations::{self as mig, Tiles};
use super::mouse::{self, Selection, token_at};
use super::theme::{self, AMBER, BLUE, GREEN, PURPLE, RED, TRACK};
use super::widgets::{
    Findings, HEADER_HEIGHT, Header, NodeCards, NodeTiles, PartitionTiles, PlacementBars,
    RESTORE_HEIGHT, RestoreCard, RichTable, SortedBy, chain_view, generational_span, logs_table,
    node_span, nodes_table, panel, partitions_table, replicas_table, show_node_cards,
};
use crate::connection::ConnectionInfo;
use crate::observe::migrations::{DefinitionGroup, JobGroup, JobState};
use crate::observe::sql;
use crate::observe::{
    ClusterView, Finding, LocatedAddress, LogPlacement, LogView, Mode, NodeView, PartitionHealth,
    PartitionPlacement, PartitionView, ReaderPhase, ReaderView, Replay, SequencerState, Severity,
    SnapshotBytes, SnapshotToTail, Subject, analyze, short_duration, start_label,
};
use crate::render::{Verdict, compress_ids, group_findings, snapshot_taken};

/// Samples of the rates kept for the sparklines.
const HISTORY: usize = 120;

/// The most time between the clicks of a double-click.
const DOUBLE_CLICK: Duration = Duration::from_millis(400);

/// How long the footer shows a notice, like what was copied.
const NOTICE: Duration = Duration::from_secs(3);

/// Marks the selected row of a list.
const HIGHLIGHT: &str = "▶ ";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tab {
    Overview,
    Partitions,
    Logs,
    Nodes,
    Findings,
    /// the partition stores' migration jobs: their progress by definition and replica
    Migrations,
    /// the partition stores' registries: their indexes, statistics and migrations
    Registry,
}

const TABS: [Tab; 7] = [
    Tab::Overview,
    Tab::Partitions,
    Tab::Logs,
    Tab::Nodes,
    Tab::Findings,
    Tab::Migrations,
    Tab::Registry,
];

pub struct Options {
    pub tab: Tab,
    pub interval: Duration,
    pub unhealthy_only: bool,
    pub partition_sort: PartitionSort,
}

/// What a list can be ordered by. Each key has a natural direction: ids ascending, the worst
/// or the largest first.
trait SortKey: Copy + PartialEq + 'static {
    type Item;
    const ALL: &'static [Self];
    /// the table column showing the key
    fn column(self) -> usize;
    /// whether the natural direction puts the largest first
    fn descending(self) -> bool;
    fn compare(self, a: &Self::Item, b: &Self::Item) -> Ordering;
}

/// A list's order: a key, in its natural direction or reversed.
#[derive(Clone, Copy)]
struct Sorting<K> {
    key: K,
    reversed: bool,
}

impl<K: SortKey> Sorting<K> {
    fn new(key: K) -> Self {
        Self {
            key,
            reversed: false,
        }
    }

    /// The next key, in its natural direction.
    fn cycle(&mut self) {
        let at = K::ALL.iter().position(|k| *k == self.key).unwrap_or(0);
        self.key = K::ALL[(at + 1) % K::ALL.len()];
        self.reversed = false;
    }

    /// Orders by the key in `column`, or reverses the order when it already is by that key.
    fn by_column(&mut self, column: usize) {
        if self.key.column() == column {
            self.reversed ^= true;
        } else if let Some(key) = K::ALL.iter().find(|k| k.column() == column) {
            *self = Self::new(*key);
        }
    }

    fn sort(&self, items: &mut [&K::Item]) {
        items.sort_by(|a, b| {
            let order = self.key.compare(a, b);
            if self.reversed {
                order.reverse()
            } else {
                order
            }
        });
    }

    /// The column to highlight in the table's header, with the direction the rows go.
    fn sorted_by(&self) -> SortedBy {
        SortedBy {
            column: self.key.column(),
            descending: self.key.descending() != self.reversed,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PartitionSort {
    Partition,
    Health,
    Leader,
    Lag,
    Epoch,
}

impl SortKey for PartitionSort {
    type Item = PartitionView;
    const ALL: &'static [Self] = &[
        Self::Partition,
        Self::Health,
        Self::Leader,
        Self::Lag,
        Self::Epoch,
    ];

    fn column(self) -> usize {
        match self {
            Self::Partition => 0,
            Self::Health => 1,
            Self::Leader => 2,
            Self::Epoch => 3,
            Self::Lag => 6,
        }
    }

    fn descending(self) -> bool {
        !matches!(self, Self::Partition | Self::Leader)
    }

    fn compare(self, a: &PartitionView, b: &PartitionView) -> Ordering {
        let lag = |p: &PartitionView| {
            p.replicas
                .iter()
                .filter(|r| p.counts(r))
                .filter_map(|r| r.lag)
                .max()
        };
        match self {
            Self::Partition => Ordering::Equal,
            Self::Health => b.health.cmp(&a.health),
            Self::Leader => a.leader.cmp(&b.leader),
            Self::Lag => lag(b).cmp(&lag(a)),
            Self::Epoch => b.epoch.cmp(&a.epoch),
        }
        .then(a.id.cmp(&b.id))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LogSort {
    Log,
    State,
    Segments,
    Retained,
    Sequencer,
}

impl SortKey for LogSort {
    type Item = LogView;
    const ALL: &'static [Self] = &[
        Self::Log,
        Self::State,
        Self::Segments,
        Self::Retained,
        Self::Sequencer,
    ];

    fn column(self) -> usize {
        match self {
            Self::Log => 0,
            Self::State => 1,
            Self::Segments => 2,
            Self::Retained => 6,
            Self::Sequencer => 7,
        }
    }

    fn descending(self) -> bool {
        !matches!(self, Self::Log | Self::Sequencer)
    }

    fn compare(self, a: &LogView, b: &LogView) -> Ordering {
        // how much attention the log needs, as its state column shows
        let rank = |l: &LogView| {
            if l.is_down() {
                3
            } else if l.sealed || l.sequencer_state == Some(SequencerState::Restarted) {
                2
            } else if l.is_nodeset_degraded() {
                1
            } else {
                0
            }
        };
        match self {
            Self::Log => Ordering::Equal,
            Self::State => rank(b).cmp(&rank(a)),
            Self::Segments => b.segments.cmp(&a.segments),
            Self::Retained => b.retained.cmp(&a.retained),
            Self::Sequencer => a.sequencer.cmp(&b.sequencer),
        }
        .then(a.id.cmp(&b.id))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NodeSort {
    Node,
    Status,
    Leaders,
    Replicas,
    Sequencers,
    Uptime,
}

impl SortKey for NodeSort {
    type Item = NodeView;
    const ALL: &'static [Self] = &[
        Self::Node,
        Self::Status,
        Self::Leaders,
        Self::Replicas,
        Self::Sequencers,
        Self::Uptime,
    ];

    fn column(self) -> usize {
        match self {
            Self::Node => 0,
            Self::Status => 2,
            Self::Uptime => 3,
            // the leadership bar shows the replicas a node leads and follows
            Self::Replicas => 5,
            Self::Leaders => 6,
            Self::Sequencers => 8,
        }
    }

    fn descending(self) -> bool {
        !matches!(self, Self::Node | Self::Uptime)
    }

    fn compare(self, a: &NodeView, b: &NodeView) -> Ordering {
        let replicas = |n: &NodeView| n.partitions.leaders + n.partitions.followers;
        match self {
            Self::Node => Ordering::Equal,
            // the status column's health travels with the node, see `node_health`
            Self::Status => node_rank(b).cmp(&node_rank(a)),
            Self::Leaders => b.partitions.leaders.cmp(&a.partitions.leaders),
            Self::Replicas => replicas(b).cmp(&replicas(a)),
            Self::Sequencers => b.logs.sequencer.cmp(&a.logs.sequencer),
            // dead nodes have no uptime, and come first with the most recent restarts
            Self::Uptime => a.uptime_s.cmp(&b.uptime_s),
        }
        .then(a.plain().cmp(&b.plain()))
    }
}

/// How much attention a node needs: dead, unreachable, then the rest.
fn node_rank(node: &NodeView) -> u8 {
    match node.liveness {
        crate::observe::Liveness::Dead => 2,
        crate::observe::Liveness::Unknown => 1,
        _ if node.seen_versions.is_none() => 1,
        _ => 0,
    }
}

/// Runs the dashboard until the user quits.
/// What the dashboard shows: the cluster as it changes, or the samples of a dump.
pub enum Feed<'a> {
    Live(&'a ConnectionInfo),
    /// views of a dump's samples, oldest first
    Recorded(Vec<ClusterView>),
}

/// Runs the dashboard until the user quits.
pub async fn run(feed: Feed<'_>, options: Options) -> anyhow::Result<()> {
    let mut app = App::new(options);
    let (updates_tx, mut updates) = mpsc::channel(1);
    let refresh = Arc::new(Notify::new());
    // whether the fetches read the migration tables: only while a view shows them
    let migrations_shown = Arc::new(AtomicBool::new(app.shows_migrations()));
    let fetcher = match feed {
        Feed::Live(connection) => Some(tokio::spawn(fetch_loop(
            connection.clone(),
            app.interval,
            updates_tx,
            Arc::clone(&refresh),
            Arc::clone(&migrations_shown),
        ))),
        Feed::Recorded(views) => {
            app.replay(views);
            None
        }
    };

    let (events_tx, mut events) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        while !events_tx.is_closed() {
            if event::poll(Duration::from_millis(100)).unwrap_or(false)
                && let Ok(event) = event::read()
                && events_tx.send(event).is_err()
            {
                break;
            }
        }
    });

    let mut terminal = ratatui::try_init()?;
    // restores the terminal however the loop ends
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = mouse::capture(false);
            ratatui::restore();
        }
    }
    let _restore = Restore;
    mouse::capture(true)?;

    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        terminal.draw(|frame| app.draw(frame))?;
        let action = tokio::select! {
            Some(update) = updates.recv() => {
                app.update(update);
                Action::None
            }
            Some(event) = events.recv() => match event {
                Event::Key(key) if key.kind == KeyEventKind::Press => app.on_key(key),
                Event::Mouse(mouse) => app.on_mouse(mouse),
                _ => Action::None,
            },
            _ = tick.tick() => Action::None,
        };
        match action {
            Action::Quit => break,
            Action::Refresh => refresh.notify_one(),
            Action::Copy(text) => {
                if let Err(err) = mouse::copy_to_clipboard(&text) {
                    app.notice = Some((Instant::now(), format!("can't copy: {err}")));
                }
            }
            Action::None => {}
        }
        // and at once when such a view opens
        let shown = app.shows_migrations();
        if !migrations_shown.swap(shown, atomic::Ordering::Relaxed) && shown {
            refresh.notify_one();
        }
    }
    if let Some(fetcher) = fetcher {
        fetcher.abort();
    }
    Ok(())
}

type Update = Result<(ClusterView, Vec<Finding>), String>;

async fn fetch_loop(
    connection: ConnectionInfo,
    interval: Duration,
    updates: mpsc::Sender<Update>,
    refresh: Arc<Notify>,
    migrations_shown: Arc<AtomicBool>,
) {
    loop {
        connection.reset().await;
        // they cost every worker a report of each of its replicas, with RocksDB's size estimates
        let tables: &[&str] = if migrations_shown.load(atomic::Ordering::Relaxed) {
            sql::MIGRATIONS
        } else {
            &[]
        };
        let update = ClusterView::fetch_with(&connection, tables)
            .await
            .map(|view| {
                let findings = analyze(&view);
                (view, findings)
            })
            .map_err(|err| err.to_string());
        if updates.send(update).await.is_err() {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = refresh.notified() => {}
        }
    }
}

#[derive(Debug, PartialEq)]
enum Action {
    None,
    Quit,
    Refresh,
    /// put the text on the clipboard
    Copy(String),
}

/// What a click on part of the screen does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Hit {
    Tab(Tab),
    /// a column's header in the view's list: orders the list by it
    Column(usize),
    Partition(u32),
    Log(u32),
    Node(PlainNodeId),
    /// a definition's jobs, by its index in the listed ones
    JobGroup(usize),
    /// a definition in the registries, by its index in the listed ones
    Definition(usize),
    /// a finding, by its index
    Finding(usize),
    /// a key shown in the footer: as if it was pressed
    Key(KeyCode),
}

/// Values sampled at each refresh, turned into per-second rates.
#[derive(Default)]
struct Series(VecDeque<(Instant, u64)>);

impl Series {
    fn push(&mut self, at: Instant, value: u64) {
        self.0.push_back((at, value));
        while self.0.len() > HISTORY + 1 {
            self.0.pop_front();
        }
    }

    /// Increase per second between consecutive samples.
    fn rates(&self) -> Vec<u64> {
        self.0
            .iter()
            .tuple_windows()
            .map(|((t0, v0), (t1, v1))| {
                let secs = (*t1 - *t0).as_secs_f64().max(0.001);
                (v1.saturating_sub(*v0) as f64 / secs) as u64
            })
            .collect()
    }

    fn values(&self) -> Vec<u64> {
        self.0.iter().map(|(_, v)| *v).collect()
    }
}

#[derive(Default)]
struct History {
    /// sum of all log tails: the cluster's appends
    appends: Series,
    /// per log: its tail
    tails: HashMap<u32, Series>,
    /// per partition: its leader's applied LSN
    applied: HashMap<u32, Series>,
    /// per partition: the largest lag of its replicas
    lag: HashMap<u32, Series>,
    /// per log: how far its slowest tailing reader is behind the tail
    reader_lag: HashMap<u32, Series>,
    /// per read stream: its state and since when the dashboard has seen it in that state
    reader_since: HashMap<ReaderKey, (String, Instant)>,
    /// per read stream: the bytes it read, by its own counter, which restarts with the stream
    reader_bytes: HashMap<ReaderKey, Series>,
    /// per definition: the rows its jobs changed
    rows_changed: HashMap<String, Series>,
    /// the source rows the migration jobs' walks examined, in one copy of the data
    rows_walked: Series,
}

/// Who reads `log` with `reader`, as short as the log's details allow: the role alone for the
/// processor of the log's own partition, else its name and role. The chain above the readers
/// shows which segment each reads.
fn reader_owner(log: &LogView, reader: &ReaderView) -> String {
    let own = log
        .partition_id
        .is_some_and(|p| reader.name.as_deref() == Some(format!("pp-{p}").as_str()));
    match (&reader.role, own) {
        (Some(role), true) => role.clone(),
        _ => reader.owner().unwrap_or_else(|| "-".to_owned()),
    }
}

/// A read stream across samples: its log, node and name, and whether it tails the log. Streams
/// that share all four can't be told apart.
type ReaderKey = (u32, PlainNodeId, Option<String>, bool);

fn reader_key(log: u32, reader: &ReaderView) -> ReaderKey {
    (log, reader.node, reader.name.clone(), reader.tailing)
}

impl History {
    fn record(&mut self, view: &ClusterView, at: Instant) {
        let mut total = 0;
        for log in &view.logs {
            if let Some(tail) = log.tail_lsn {
                total += tail;
                self.tails.entry(log.id).or_default().push(at, tail);
            }
            if let Some(behind) = log.readers.iter().filter_map(|r| r.behind).max() {
                self.reader_lag.entry(log.id).or_default().push(at, behind);
            }
            let keys: Vec<ReaderKey> = log.readers.iter().map(|r| reader_key(log.id, r)).collect();
            let shared: HashSet<ReaderKey> = keys.iter().duplicates().cloned().collect();
            for (reader, key) in log.readers.iter().zip(keys) {
                // streams that can't be told apart get no history
                if shared.contains(&key) {
                    self.reader_bytes.remove(&key);
                    self.reader_since.remove(&key);
                    continue;
                }
                if let Some(bytes) = reader.bytes_read {
                    self.reader_bytes
                        .entry(key.clone())
                        .or_default()
                        .push(at, bytes);
                }
                match self.reader_since.get(&key) {
                    Some((state, _)) if *state == reader.state => {}
                    _ => {
                        self.reader_since.insert(key, (reader.state.clone(), at));
                    }
                }
            }
        }
        if total > 0 {
            self.appends.push(at, total);
        }
        if let Some(migrations) = &view.migrations {
            let groups = migrations.job_groups();
            for group in &groups {
                self.rows_changed
                    .entry(group.name.to_owned())
                    .or_default()
                    .push(at, group.rows_changed());
            }
            if !groups.is_empty() {
                let walked = JobGroup::merged(&groups).rows_walked();
                self.rows_walked.push(at, walked);
            }
        }
        for p in &view.partitions {
            if let Some(applied) = p.leader_replica().and_then(|r| r.applied_lsn) {
                self.applied.entry(p.id).or_default().push(at, applied);
            }
            if let Some(lag) = p.replicas.iter().filter_map(|r| r.lag).max() {
                self.lag.entry(p.id).or_default().push(at, lag);
            }
        }
    }
}

struct App {
    tab: Tab,
    interval: Duration,
    unhealthy_only: bool,
    show_help: bool,
    view: Option<ClusterView>,
    findings: Vec<Finding>,
    updated_at: Option<Instant>,
    error: Option<(Instant, String)>,
    history: History,
    selected_partition: Option<u32>,
    selected_log: Option<u32>,
    selected_node: Option<PlainNodeId>,
    /// the definition selected in the migrations view
    selected_job_group: Option<String>,
    /// the definition selected in the registry view
    selected_definition: Option<String>,
    /// whether the registry view lists the dropped entries
    show_dropped: bool,
    partitions_state: TableState,
    logs_state: TableState,
    nodes_state: TableState,
    job_groups_state: TableState,
    definitions_state: TableState,
    findings_scroll: u16,
    /// the finding selected in the findings view
    selected_finding: usize,
    partition_sort: Sorting<PartitionSort>,
    log_sort: Sorting<LogSort>,
    node_sort: Sorting<NodeSort>,
    /// what can be clicked on the last frame drawn, topmost last
    hits: Vec<(Rect, Hit)>,
    /// the insides of the panels on the last frame drawn: a selection stays within one
    panes: Vec<Rect>,
    /// where a word wrapped from the row above resumes on the last frame drawn
    wraps: Vec<Position>,
    /// the last frame drawn, to copy text from
    screen: Buffer,
    /// text being selected with the mouse, or that was copied last
    selection: Option<Selection>,
    /// when and where the last click that a second one can make a double-click was
    last_click: Option<(Instant, Position)>,
    /// a message for the footer, like what was copied, and since when
    notice: Option<(Instant, String)>,
    /// the dump shown instead of the cluster
    recording: Option<Recording>,
}

/// A dump the dashboard shows instead of the cluster.
struct Recording {
    /// when its newest sample came in, on the dashboard's clock: the dashboard's data stays there
    at: Instant,
    samples: usize,
    /// from the oldest sample to the newest
    span: Duration,
}

impl App {
    fn new(options: Options) -> Self {
        Self {
            tab: options.tab,
            interval: options.interval,
            unhealthy_only: options.unhealthy_only,
            show_help: false,
            view: None,
            findings: Vec::new(),
            updated_at: None,
            error: None,
            history: History::default(),
            selected_partition: None,
            selected_log: None,
            selected_node: None,
            selected_job_group: None,
            selected_definition: None,
            show_dropped: false,
            partitions_state: TableState::default(),
            logs_state: TableState::default(),
            nodes_state: TableState::default(),
            job_groups_state: TableState::default(),
            definitions_state: TableState::default(),
            findings_scroll: 0,
            selected_finding: 0,
            partition_sort: Sorting::new(options.partition_sort),
            log_sort: Sorting::new(LogSort::Log),
            node_sort: Sorting::new(NodeSort::Node),
            hits: Vec::new(),
            panes: Vec::new(),
            wraps: Vec::new(),
            screen: Buffer::empty(Rect::default()),
            selection: None,
            last_click: None,
            notice: None,
            recording: None,
        }
    }

    fn update(&mut self, update: Update) {
        self.update_at(update, Instant::now());
    }

    /// Whether the view shown needs the migration tables.
    fn shows_migrations(&self) -> bool {
        matches!(self.tab, Tab::Migrations | Tab::Registry)
    }

    fn update_at(&mut self, update: Update, at: Instant) {
        match update {
            Ok((view, findings)) => {
                self.history.record(&view, at);
                self.view = Some(view);
                self.findings = findings;
                self.updated_at = Some(at);
                self.error = None;
            }
            Err(err) => self.error = Some((at, err)),
        }
    }

    /// Shows a dump's samples, oldest first, as if they had come in when they were taken, and
    /// stops the clock at the newest.
    fn replay(&mut self, views: Vec<ClusterView>) {
        let (Some(first), Some(newest)) = (views.first(), views.last()) else {
            return;
        };
        let (first, newest) = (first.captured_at, newest.captured_at);
        let at = Instant::now();
        let samples = views.len();
        for view in views {
            let before = (newest - view.captured_at).to_std().unwrap_or_default();
            let findings = analyze(&view);
            self.update_at(Ok((view, findings)), at.checked_sub(before).unwrap_or(at));
        }
        self.recording = Some(Recording {
            at,
            samples,
            span: (newest - first).to_std().unwrap_or_default(),
        });
    }

    /// The time the dashboard's data is at: now, or a dump's newest sample.
    fn now(&self) -> Instant {
        self.recording.as_ref().map_or_else(Instant::now, |r| r.at)
    }

    fn partitions(&self) -> Vec<&PartitionView> {
        let mut partitions = self
            .view
            .as_ref()
            .map(|v| filter_partitions(v, self.unhealthy_only))
            .unwrap_or_default();
        self.partition_sort.sort(&mut partitions);
        partitions
    }

    fn logs(&self) -> Vec<&LogView> {
        let mut logs = self
            .view
            .as_ref()
            .map(|v| filter_logs(v, &self.findings, self.unhealthy_only))
            .unwrap_or_default();
        self.log_sort.sort(&mut logs);
        logs
    }

    fn nodes(&self) -> Vec<&NodeView> {
        let mut nodes: Vec<&NodeView> = self.view.iter().flat_map(|v| &v.nodes).collect();
        self.node_sort.sort(&mut nodes);
        nodes
    }

    fn on_key(&mut self, key: KeyEvent) -> Action {
        self.selection = None;
        if self.show_help {
            self.show_help = false;
            return Action::None;
        }
        let tab_index = TABS.iter().position(|t| *t == self.tab).unwrap_or(0);
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => return Action::Quit,
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                return Action::Quit;
            }
            KeyCode::Char('r') => return Action::Refresh,
            KeyCode::Char('?') => self.show_help = true,
            KeyCode::Char('u') => self.unhealthy_only = !self.unhealthy_only,
            KeyCode::Char('d') if self.tab == Tab::Registry => {
                self.show_dropped = !self.show_dropped;
            }
            KeyCode::Char('s') => match self.tab {
                Tab::Partitions => self.partition_sort.cycle(),
                Tab::Logs => self.log_sort.cycle(),
                Tab::Nodes => self.node_sort.cycle(),
                Tab::Overview | Tab::Findings | Tab::Migrations | Tab::Registry => {}
            },
            KeyCode::Char('S') => match self.tab {
                Tab::Partitions => self.partition_sort.reversed ^= true,
                Tab::Logs => self.log_sort.reversed ^= true,
                Tab::Nodes => self.node_sort.reversed ^= true,
                Tab::Overview | Tab::Findings | Tab::Migrations | Tab::Registry => {}
            },
            KeyCode::Tab | KeyCode::Right | KeyCode::Char('l') => {
                self.tab = TABS[(tab_index + 1) % TABS.len()];
            }
            KeyCode::BackTab | KeyCode::Left | KeyCode::Char('h') => {
                self.tab = TABS[(tab_index + TABS.len() - 1) % TABS.len()];
            }
            KeyCode::Char(c @ '1'..='7') => self.tab = TABS[c as usize - '1' as usize],
            KeyCode::Down | KeyCode::Char('j') => self.move_selection(1),
            KeyCode::Up | KeyCode::Char('k') => self.move_selection(-1),
            KeyCode::PageDown => self.move_selection(10),
            KeyCode::PageUp => self.move_selection(-10),
            KeyCode::Home | KeyCode::Char('g') => self.move_selection(i64::MIN / 2),
            KeyCode::End | KeyCode::Char('G') => self.move_selection(i64::MAX / 2),
            KeyCode::Enter => self.open(),
            _ => {}
        }
        Action::None
    }

    /// A click acts on what's under it, a drag selects text and copies it, a double-click
    /// copies the word under it, and the wheel moves the selection.
    fn on_mouse(&mut self, mouse: MouseEvent) -> Action {
        let at = Position::new(mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) if self.show_help => {
                self.show_help = false;
                self.selection = None;
            }
            MouseEventKind::Down(MouseButton::Left) => {
                self.selection = Some(Selection::new(self.pane_at(at), at));
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                if let Some(selection) = &mut self.selection {
                    selection.extend_to(at);
                }
            }
            MouseEventKind::Up(MouseButton::Left) => match self.selection {
                // what was copied stays highlighted until the next click or key
                Some(selection) if selection.dragged => {
                    self.last_click = None;
                    return self.copy(selection.text(&self.screen, &self.wraps));
                }
                Some(_) => {
                    self.selection = None;
                    return self.click(at);
                }
                None => {}
            },
            MouseEventKind::ScrollDown if !self.show_help => self.move_selection(1),
            MouseEventKind::ScrollUp if !self.show_help => self.move_selection(-1),
            _ => {}
        }
        Action::None
    }

    /// The innermost panel at `at`.
    fn pane_at(&self, at: Position) -> Rect {
        self.panes
            .iter()
            .filter(|pane| pane.contains(at))
            .min_by_key(|pane| pane.area())
            .copied()
            .unwrap_or(self.screen.area)
    }

    /// A click that didn't drag: acts on what's under it, or copies the word under it when it
    /// completes a double-click.
    fn click(&mut self, at: Position) -> Action {
        let now = Instant::now();
        if self
            .last_click
            .take()
            .is_some_and(|(when, pos)| pos == at && now.duration_since(when) <= DOUBLE_CLICK)
        {
            return match token_at(&self.screen, self.pane_at(at), &self.wraps, at) {
                Some(token) => self.copy(token),
                None => Action::None,
            };
        }
        let tab = self.tab;
        let hit = self
            .hits
            .iter()
            .rev()
            .find(|(area, _)| area.contains(at))
            .map(|(_, hit)| *hit);
        let action = hit.map_or(Action::None, |hit| self.on_hit(hit));
        // a second click copies, unless the first pressed a button or changed the view; on a
        // finding, it opens it
        let selects = hit.is_none_or(|hit| {
            matches!(
                hit,
                Hit::Partition(_)
                    | Hit::Log(_)
                    | Hit::Node(_)
                    | Hit::JobGroup(_)
                    | Hit::Definition(_)
            )
        });
        if selects && self.tab == tab {
            self.last_click = Some((now, at));
        }
        action
    }

    fn on_hit(&mut self, hit: Hit) -> Action {
        match hit {
            Hit::Tab(tab) => self.tab = tab,
            Hit::Column(column) => match self.tab {
                Tab::Partitions => self.partition_sort.by_column(column),
                Tab::Logs => self.log_sort.by_column(column),
                Tab::Nodes => self.node_sort.by_column(column),
                Tab::Overview | Tab::Findings | Tab::Migrations | Tab::Registry => {}
            },
            Hit::Partition(id) => self.go_to(Subject::Partition(id)),
            Hit::Log(id) => self.go_to(Subject::Log(id)),
            Hit::Node(id) => self.go_to(Subject::Node(id)),
            Hit::JobGroup(at) => {
                self.selected_job_group = self.job_group_names().get(at).cloned();
            }
            Hit::Definition(at) => {
                self.selected_definition = self.definition_names().get(at).cloned();
            }
            // a click on the selected finding opens it
            Hit::Finding(at) if self.tab == Tab::Findings && self.selected_finding == at => {
                self.open();
            }
            Hit::Finding(at) => {
                self.tab = Tab::Findings;
                self.selected_finding = at;
            }
            Hit::Key(code) => return self.on_key(KeyEvent::new(code, KeyModifiers::NONE)),
        }
        Action::None
    }

    /// Copies `text`, and says so in the footer.
    fn copy(&mut self, text: String) -> Action {
        if text.trim().is_empty() {
            return Action::None;
        }
        let what = match text.lines().count() {
            1 if text.chars().count() <= 40 => text.clone(),
            1 => format!("{} characters", text.chars().count()),
            lines => format!("{lines} lines"),
        };
        self.notice = Some((Instant::now(), format!("copied {what}")));
        Action::Copy(text)
    }

    fn move_selection(&mut self, by: i64) {
        fn step<T: Clone + PartialEq>(ids: &[T], current: Option<T>, by: i64) -> Option<T> {
            if ids.is_empty() {
                return None;
            }
            let at = current.and_then(|c| ids.iter().position(|id| *id == c));
            let next = match at {
                Some(at) => (at as i64).saturating_add(by),
                None => 0,
            };
            Some(ids[next.clamp(0, ids.len() as i64 - 1) as usize].clone())
        }
        match self.tab {
            Tab::Partitions => {
                let ids: Vec<u32> = self.partitions().iter().map(|p| p.id).collect();
                self.selected_partition = step(&ids, self.selected_partition, by);
            }
            Tab::Logs => {
                let ids: Vec<u32> = self.logs().iter().map(|l| l.id).collect();
                self.selected_log = step(&ids, self.selected_log, by);
            }
            Tab::Nodes => {
                let ids: Vec<PlainNodeId> = self.nodes().iter().map(|n| n.plain()).collect();
                self.selected_node = step(&ids, self.selected_node, by);
            }
            Tab::Migrations => {
                let names = self.job_group_names();
                self.selected_job_group = step(&names, self.selected_job_group.take(), by);
            }
            Tab::Registry => {
                let names = self.definition_names();
                self.selected_definition = step(&names, self.selected_definition.take(), by);
            }
            Tab::Overview => {
                self.findings_scroll =
                    (i64::from(self.findings_scroll) + by).clamp(0, 10_000) as u16;
            }
            Tab::Findings => {
                let last = self.findings.len().saturating_sub(1) as i64;
                self.selected_finding = (self.selected_finding as i64)
                    .saturating_add(by)
                    .clamp(0, last) as usize;
            }
        }
    }

    /// Enter: from the overview, the findings; from the findings, the selected finding's subject.
    fn open(&mut self) {
        match self.tab {
            Tab::Overview => {
                self.tab = Tab::Findings;
                self.selected_finding = 0;
            }
            Tab::Findings => {
                if let Some(finding) = self.findings.get(self.selected_finding) {
                    self.go_to(finding.subject);
                }
            }
            Tab::Partitions | Tab::Logs | Tab::Nodes | Tab::Migrations | Tab::Registry => {}
        }
    }

    fn go_to(&mut self, subject: Subject) {
        match subject {
            Subject::Partition(id) => {
                self.tab = Tab::Partitions;
                self.selected_partition = Some(id);
            }
            Subject::Log(id) => {
                self.tab = Tab::Logs;
                self.selected_log = Some(id);
            }
            Subject::Node(id) => {
                self.tab = Tab::Nodes;
                self.selected_node = Some(id);
            }
            Subject::Metadata => self.tab = Tab::Nodes,
            Subject::Cluster => {}
        }
    }

    fn draw(&mut self, frame: &mut Frame) {
        self.hits.clear();
        self.panes.clear();
        self.wraps.clear();
        self.draw_screen(frame);
        self.screen = frame.buffer_mut().clone();
        if let Some(selection) = self.selection.filter(|s| s.dragged) {
            selection.highlight(frame.buffer_mut());
        }
    }

    fn draw_screen(&mut self, frame: &mut Frame) {
        let area = frame.area();
        let [header, tabs, body, footer] = Layout::vertical([
            Constraint::Length(HEADER_HEIGHT),
            Constraint::Length(1),
            Constraint::Fill(1),
            Constraint::Length(1),
        ])
        .areas(area);

        let Some(view) = &self.view else {
            let message = match &self.error {
                Some((_, err)) => {
                    Line::styled(format!("Can't read the cluster: {err}"), theme::fg(RED))
                }
                None => Line::styled("Connecting to the cluster…", theme::muted()),
            };
            frame.render_widget(
                Paragraph::new(message).centered().wrap(Wrap { trim: true }),
                Rect {
                    y: area.height / 2,
                    height: 3,
                    ..area
                },
            );
            return;
        };

        frame.render_widget(
            Header {
                view,
                verdict: Verdict::of(&self.findings),
                status: self.status_line(),
            },
            header,
        );
        self.panes.extend([inside(header), tabs, footer]);
        self.draw_tabs(frame, tabs);
        match self.tab {
            Tab::Overview => self.draw_overview(frame, body),
            Tab::Partitions => self.draw_partitions(frame, body),
            Tab::Logs => self.draw_logs(frame, body),
            Tab::Nodes => self.draw_nodes(frame, body),
            Tab::Migrations => self.draw_migrations(frame, body),
            Tab::Registry => self.draw_registry(frame, body),
            Tab::Findings => {
                self.selected_finding = self
                    .selected_finding
                    .min(self.findings.len().saturating_sub(1));
                let findings = Findings {
                    lines: group_findings(&self.findings, usize::MAX),
                    scroll: 0,
                    selected: (!self.findings.is_empty()).then_some(self.selected_finding),
                };
                self.panes.push(inside(body));
                self.hits.extend(
                    findings
                        .rows(body)
                        .into_iter()
                        .map(|(row, line)| (row, Hit::Finding(findings.lines[line].first))),
                );
                frame.render_widget(findings, body);
            }
        }
        self.draw_footer(frame, footer);
        if self.show_help {
            draw_help(frame, area, self.recording.is_none());
        }
    }

    fn status_line(&self) -> Line<'static> {
        if let (Some(recording), Some(view)) = (&self.recording, &self.view) {
            return Line::from(vec![
                Span::styled(" ◼ ", theme::fg(BLUE)),
                Span::styled(snapshot_taken(view.captured_at), theme::bold()),
                Span::styled(
                    format!(
                        " · {} samples over {:.0}s ",
                        recording.samples,
                        recording.span.as_secs_f64()
                    ),
                    theme::muted(),
                ),
            ]);
        }
        let ago = |at: Instant| short_duration(at.elapsed().as_secs() as i64);
        let mut spans = vec![Span::raw(" ")];
        if let Some((at, err)) = &self.error {
            spans.push(Span::styled(
                format!("▲ refresh failed {} ago: {} ", ago(*at), first_line(err)),
                theme::fg(AMBER),
            ));
        }
        spans.push(Span::styled("● live", theme::fg(GREEN)));
        spans.push(Span::styled(
            format!(
                " · every {}s · updated {} ago ",
                self.interval.as_secs_f32(),
                self.updated_at.map_or_else(|| "-".to_owned(), ago)
            ),
            theme::muted(),
        ));
        Line::from(spans)
    }

    fn draw_tabs(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let problems = |subject: fn(&Subject) -> bool| {
            self.findings
                .iter()
                .filter(|f| f.severity > Severity::Info && subject(&f.subject))
                .map(|f| f.subject)
                .unique()
                .count()
        };
        let count = |n: usize, bad: usize| {
            if bad > 0 {
                Span::styled(format!(" {bad}/{n}"), theme::fg(AMBER))
            } else {
                Span::styled(format!(" {n}"), theme::muted())
            }
        };
        let worst = self.findings.iter().map(|f| f.severity).max();
        let titles = vec![
            Line::from(" Overview "),
            Line::from(vec![
                Span::raw(" Partitions"),
                count(
                    view.partitions.len(),
                    problems(|s| matches!(s, Subject::Partition(_))),
                ),
                Span::raw(" "),
            ]),
            Line::from(vec![
                Span::raw(" Logs"),
                count(view.logs.len(), problems(|s| matches!(s, Subject::Log(_)))),
                Span::raw(" "),
            ]),
            Line::from(vec![
                Span::raw(" Nodes"),
                count(
                    view.nodes.len(),
                    problems(|s| matches!(s, Subject::Node(_))),
                ),
                Span::raw(" "),
            ]),
            Line::from(vec![
                Span::raw(" Findings "),
                Span::styled(
                    self.findings
                        .iter()
                        .filter(|f| f.severity > Severity::Info)
                        .count()
                        .to_string(),
                    worst
                        .filter(|s| *s > Severity::Info)
                        .map_or_else(theme::muted, |s| theme::fg(theme::severity(s))),
                ),
                Span::raw(" "),
            ]),
            migrations_title(view),
            registry_title(view),
        ];
        // as `Tabs` lays them out: a space before each title, a divider after
        let mut x = area.x;
        for (tab, title) in TABS.iter().zip(&titles) {
            let width = 1 + title.width() as u16;
            self.hits.push((
                Rect::new(x, area.y, width, 1).intersection(area),
                Hit::Tab(*tab),
            ));
            x = x.saturating_add(width + 1);
        }
        let selected = TABS.iter().position(|t| *t == self.tab).unwrap_or(0);
        frame.render_widget(
            Tabs::new(titles)
                .select(selected)
                .divider(Span::styled("│", theme::border()))
                .padding(" ", "")
                .highlight_style(theme::pill(theme::BLUE)),
            area,
        );
    }

    /// The keys, which can also be clicked, and a notice on the right.
    fn draw_footer(&mut self, frame: &mut Frame, area: Rect) {
        let mut keys = vec![
            ("q", "quit", Some(KeyCode::Char('q'))),
            ("⇥/1-7", "views", Some(KeyCode::Tab)),
            ("↑↓", "select", None),
            (
                "u",
                if self.unhealthy_only {
                    "show all"
                } else {
                    "unhealthy only"
                },
                Some(KeyCode::Char('u')),
            ),
        ];
        if matches!(self.tab, Tab::Partitions | Tab::Logs | Tab::Nodes) {
            keys.push(("s/S", "sort, reverse", Some(KeyCode::Char('s'))));
        }
        if self.tab == Tab::Registry {
            keys.push((
                "d",
                if self.show_dropped {
                    "hide dropped"
                } else {
                    "show dropped"
                },
                Some(KeyCode::Char('d')),
            ));
        }
        match self.tab {
            Tab::Overview => keys.push(("⏎", "findings", Some(KeyCode::Enter))),
            Tab::Findings => keys.push(("⏎", "open the finding's subject", Some(KeyCode::Enter))),
            _ => {}
        }
        if self.recording.is_none() {
            keys.push(("r", "refresh", Some(KeyCode::Char('r'))));
        }
        keys.push(("?", "help", Some(KeyCode::Char('?'))));
        let mut spans = Vec::new();
        let mut x = area.x;
        for (key, label, code) in keys {
            let key = Span::styled(format!(" {key} "), theme::bold());
            let label = Span::styled(format!("{label}  "), theme::muted());
            let width = (key.width() + label.width()) as u16;
            if let Some(code) = code {
                self.hits.push((
                    Rect::new(x, area.y, width, 1).intersection(area),
                    Hit::Key(code),
                ));
            }
            x = x.saturating_add(width);
            spans.extend([key, label]);
        }
        frame.render_widget(Paragraph::new(Line::from(spans)), area);
        if let Some((at, notice)) = &self.notice
            && at.elapsed() < NOTICE
        {
            let notice = Line::styled(format!(" {notice} "), theme::pill(GREEN));
            let width = (notice.width() as u16).min(area.width);
            let covered = Rect::new(area.right() - width, area.y, width, 1);
            // the keys it covers can't be clicked
            self.hits
                .retain(|(rect, hit)| !matches!(hit, Hit::Key(_)) || !rect.intersects(covered));
            frame.render_widget(Paragraph::new(notice).right_aligned(), area);
        }
    }

    fn draw_overview(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let cards = show_node_cards(view).then_some(NodeCards {
            view,
            selected: None,
        });
        // many nodes get a tile each; the nodes view has their details
        let tiles_of_nodes = NodeTiles { view };
        let nodes_height = match &cards {
            Some(cards) => cards.height(area.width),
            None => tiles_of_nodes.height(area.width),
        };
        let tiles = PartitionTiles {
            view,
            partitions: view.partitions.iter().collect(),
            selected: None,
        };
        // a restore that isn't done yet comes first: it explains most of what's below
        let restore = RestoreCard::of(view);
        let [
            restore_area,
            nodes_area,
            rate_area,
            tiles_area,
            findings_area,
        ] = Layout::vertical([
            Constraint::Length(if restore.is_some() { RESTORE_HEIGHT } else { 0 }),
            Constraint::Length(nodes_height),
            Constraint::Length(4),
            Constraint::Length(tiles.height(area.width)),
            Constraint::Min(3),
        ])
        .areas(area);
        if let Some(restore) = restore {
            self.panes.push(inside(restore_area));
            frame.render_widget(restore, restore_area);
        }
        match cards {
            Some(cards) => {
                for (card, node) in cards.cards(nodes_area) {
                    self.panes.push(inside(card));
                    self.hits.push((card, Hit::Node(node.plain())));
                }
                frame.render_widget(cards, nodes_area);
            }
            None => {
                self.panes.push(inside(nodes_area));
                self.hits.extend(
                    tiles_of_nodes
                        .tiles(nodes_area)
                        .into_iter()
                        .map(|(tile, node)| (tile, Hit::Node(node.plain()))),
                );
                frame.render_widget(tiles_of_nodes, nodes_area);
            }
        }
        self.draw_rate(
            frame,
            rate_area,
            "Appends",
            "records/s across all logs",
            &self.history.appends,
            BLUE,
        );
        self.panes
            .extend([rate_area, tiles_area, findings_area].map(inside));
        self.hits.extend(
            tiles
                .tiles(tiles_area)
                .into_iter()
                .map(|(tile, p)| (tile, Hit::Partition(p.id))),
        );
        frame.render_widget(tiles, tiles_area);
        let findings = Findings {
            lines: group_findings(&self.findings, 3),
            scroll: self.findings_scroll,
            selected: None,
        };
        self.hits.extend(
            findings
                .rows(findings_area)
                .into_iter()
                .map(|(row, line)| (row, Hit::Finding(findings.lines[line].first))),
        );
        frame.render_widget(findings, findings_area);
    }

    /// A panel with a sparkline of `series`' rate and its latest value in the title.
    fn draw_rate(
        &self,
        frame: &mut Frame,
        area: Rect,
        title: &str,
        unit: &str,
        series: &Series,
        color: theme::Rgb,
    ) {
        let rates = series.rates();
        let current = rates.last().copied();
        let block = panel(vec![
            Span::styled(title.to_owned(), theme::bold()),
            Span::styled(
                format!("  {}", current.map_or_else(|| "…".to_owned(), human_rate)),
                theme::fg(color).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" {unit}"), theme::muted()),
        ])
        .title_top(
            Line::styled(
                format!(
                    " peak {} ",
                    rates
                        .iter()
                        .max()
                        .copied()
                        .map_or_else(|| "-".to_owned(), human_rate)
                ),
                theme::muted(),
            )
            .right_aligned(),
        );
        let inner = block.inner(area);
        frame.render_widget(block, area);
        frame.render_widget(
            Sparkline::default()
                .data(right_anchored(&rates, inner.width))
                .style(theme::fg(color))
                .absent_value_symbol(" "),
            inner,
        );
    }

    fn split_detail(area: Rect) -> (Rect, Rect) {
        if area.width >= 150 {
            let [list, detail] =
                Layout::horizontal([Constraint::Fill(1), Constraint::Length(62)]).areas(area);
            (list, detail)
        } else {
            let [list, detail] =
                Layout::vertical([Constraint::Fill(1), Constraint::Length(16)]).areas(area);
            (list, detail)
        }
    }

    fn draw_partitions(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let mut partitions = filter_partitions(view, self.unhealthy_only);
        self.partition_sort.sort(&mut partitions);
        if self
            .selected_partition
            .is_none_or(|id| !partitions.iter().any(|p| p.id == id))
        {
            self.selected_partition = partitions.first().map(|p| p.id);
        }
        let (list, detail) = Self::split_detail(area);
        let list = with_placement(
            frame,
            list,
            PlacementBars::partitions(&PartitionPlacement::of(view, &partitions)),
            &mut self.panes,
        );
        let mut table = partitions_table(view, partitions.iter().copied(), false);
        table.sorted = Some(self.partition_sort.sorted_by());
        if self.unhealthy_only {
            table
                .title
                .push(Span::styled("  unhealthy only", theme::fg(AMBER)));
        }
        let selected = self
            .selected_partition
            .and_then(|id| partitions.iter().position(|p| p.id == id));
        self.partitions_state.select(selected);
        frame.render_stateful_widget(selectable(&table), list, &mut self.partitions_state);
        self.panes.extend([inside(list), inside(detail)]);
        list_hits::<PartitionSort>(&mut self.hits, &table, list, &self.partitions_state, |i| {
            Hit::Partition(partitions[i].id)
        });

        let Some(p) = selected.map(|i| partitions[i]) else {
            frame.render_widget(panel(vec![Span::raw("No partitions")]), detail);
            return;
        };
        let block = panel(vec![
            Span::styled(format!("Partition {}", p.id), theme::bold()),
            Span::raw("  "),
            Span::styled(
                crate::render::health_label(p.health),
                theme::fg(theme::health(p.health)),
            ),
        ]);
        let inner = block.inner(detail);
        frame.render_widget(block, detail);

        let width = pad(inner).width;
        let label = |text: &str| Span::styled(format!("{text:<9}"), theme::muted());
        let mut text = Detail::new(width);
        let mut leader = Vec::new();
        match p.leader {
            Some(l) => leader.push(generational_span(l)),
            None => leader.push(Span::styled("none", theme::fg(RED))),
        }
        if let Some(epoch) = p.epoch {
            leader.push(Span::styled(format!("  epoch e{epoch}"), theme::muted()));
        }
        text.field(label("leader"), leader);
        if let Some(m) = &p.membership {
            let mut spans = vec![Span::styled(format!("v{} ", m.version), theme::muted())];
            spans.extend(Itertools::intersperse(
                m.members.iter().map(|n| node_span(*n)),
                Span::raw(" "),
            ));
            if let Some(next) = &m.next {
                spans.push(Span::styled(
                    format!("  → v{} ", next.version),
                    theme::fg(BLUE),
                ));
                spans.extend(Itertools::intersperse(
                    next.members.iter().map(|n| node_span(*n)),
                    Span::raw(" "),
                ));
            }
            text.field(label("replicas"), spans);
        }
        let mut log = vec![Span::raw(
            p.log_id.map_or_else(|| "-".to_owned(), |l| l.to_string()),
        )];
        if let Some(sequencer) = p.sequencer {
            log.push(Span::styled("  sequencer ", theme::muted()));
            log.push(generational_span(sequencer));
        }
        if let Some(tail) = p.log_tail_lsn {
            log.push(Span::styled(format!("  tail {tail}"), theme::muted()));
        }
        text.field(label("log"), log);
        if let Some(keys) = p.key_range {
            text.field(
                label("keys"),
                Span::styled(
                    format!("{:016x}..{:016x}", keys.start, keys.end),
                    theme::muted(),
                ),
            );
        }

        // what the nodes of the replicas that are starting do, with how far a download is and
        // why a start failed
        for r in &p.replicas {
            if r.replay != Replay::Starting || r.mode == Mode::Broken {
                continue;
            }
            let start = r.start.as_ref();
            let failing = start.is_some_and(|s| s.is_failing());
            text.field(
                label("starting"),
                vec![
                    generational_span(r.node),
                    Span::raw(" "),
                    Span::styled(
                        start_label(r, view.captured_at),
                        theme::fg(if failing { RED } else { AMBER }),
                    ),
                ],
            );
            if let Some(percent) = start.and_then(|s| s.percent()) {
                let cells = usize::from(width.saturating_sub(9)).min(40);
                let done = cells * percent.min(100) as usize / 100;
                text.field(
                    label(""),
                    vec![
                        Span::styled("█".repeat(done), theme::fg(PURPLE)),
                        Span::styled("░".repeat(cells - done), theme::fg(TRACK)),
                    ],
                );
            }
            if let Some(error) = start.and_then(|s| s.last_error.as_deref()) {
                text.field(label(""), Span::styled(error.to_owned(), theme::muted()));
            }
        }

        let [info, replicas, applied, read, lag] = Layout::vertical([
            Constraint::Length(text.height() + 1),
            Constraint::Length(p.replicas.len() as u16 + p.missing.len() as u16 + 3),
            Constraint::Fill(1),
            Constraint::Fill(1),
            Constraint::Fill(1),
        ])
        .areas(inner);
        text.render(frame, pad(info), &mut self.wraps);
        self.panes.push(inside(replicas));
        let mut replica_table = replicas_table(&[p], false, view.captured_at);
        // the detail pane is narrow: keep the replica's own columns
        replica_table.title = vec![Span::styled("Replicas", theme::bold())];
        frame.render_widget(narrow(replica_table, &[2, 3, 7, 8, 9, 10]), replicas);
        self.draw_series(
            frame,
            applied,
            "applied/s",
            self.history.applied.get(&p.id),
            Shown::Rate,
            GREEN,
        );
        let leader_reads = p
            .log_id
            .zip(p.leader_replica().and_then(|r| r.reader.as_ref()))
            .and_then(|(log, reader)| self.history.reader_bytes.get(&reader_key(log, reader)));
        self.draw_series(
            frame,
            read,
            "leader reads",
            leader_reads,
            Shown::BytesRate,
            BLUE,
        );
        self.draw_series(
            frame,
            lag,
            "max lag",
            self.history.lag.get(&p.id),
            Shown::Value,
            AMBER,
        );
    }

    fn draw_series(
        &self,
        frame: &mut Frame,
        area: Rect,
        label: &str,
        series: Option<&Series>,
        shown: Shown,
        color: theme::Rgb,
    ) {
        let data = series.map_or_else(Vec::new, |s| match shown {
            Shown::Rate | Shown::BytesRate => s.rates(),
            Shown::Value => s.values(),
        });
        let current = data.last().copied();
        let [label_area, chart] =
            Layout::horizontal([Constraint::Length(22), Constraint::Fill(1)]).areas(pad(area));
        frame.render_widget(
            Paragraph::new(vec![
                Line::styled(label.to_owned(), theme::muted()),
                Line::styled(
                    current.map_or_else(
                        || "…".to_owned(),
                        |v| match shown {
                            Shown::Rate => human_rate(v),
                            Shown::BytesRate => human_bytes_rate(v),
                            Shown::Value => v.to_string(),
                        },
                    ),
                    theme::fg(color).add_modifier(Modifier::BOLD),
                ),
            ]),
            label_area,
        );
        frame.render_widget(
            Sparkline::default()
                .data(right_anchored(&data, chart.width))
                .style(theme::fg(color))
                .absent_value_symbol(" "),
            chart,
        );
    }

    fn draw_logs(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let mut logs = filter_logs(view, &self.findings, self.unhealthy_only);
        self.log_sort.sort(&mut logs);
        if self
            .selected_log
            .is_none_or(|id| !logs.iter().any(|l| l.id == id))
        {
            self.selected_log = logs.first().map(|l| l.id);
        }
        let (list, detail) = Self::split_detail(area);
        let list = with_placement(
            frame,
            list,
            PlacementBars::logs(&LogPlacement::of(view, &logs)),
            &mut self.panes,
        );
        let mut table = logs_table(view, logs.iter().copied());
        table.sorted = Some(self.log_sort.sorted_by());
        if self.unhealthy_only {
            table
                .title
                .push(Span::styled("  unhealthy only", theme::fg(AMBER)));
        }
        let selected = self
            .selected_log
            .and_then(|id| logs.iter().position(|l| l.id == id));
        self.logs_state.select(selected);
        frame.render_stateful_widget(selectable(&table), list, &mut self.logs_state);
        self.panes.extend([inside(list), inside(detail)]);
        list_hits::<LogSort>(&mut self.hits, &table, list, &self.logs_state, |i| {
            Hit::Log(logs[i].id)
        });

        let Some(log) = selected.map(|i| logs[i]) else {
            frame.render_widget(panel(vec![Span::raw("No logs")]), detail);
            return;
        };
        let block = panel(vec![Span::styled(format!("Log {}", log.id), theme::bold())]);
        let inner = block.inner(detail);
        frame.render_widget(block, detail);
        let width = pad(inner).width;
        let label = |name: &str| Span::styled(format!("{name:<11}"), theme::muted());
        let num = |v: Option<u64>| v.map_or_else(|| "-".to_owned(), |v| v.to_string());
        let mut text = Detail::new(width);
        text.field(
            label("partition"),
            log.partition_id
                .map_or_else(|| "-".to_owned(), |p| p.to_string()),
        );
        text.field(
            label("segment"),
            vec![
                Span::raw(log.tail_segment.to_string()),
                Span::styled(
                    format!(
                        "  · {} in the chain · base {} · {}",
                        log.segments, log.base_lsn, log.kind
                    ),
                    theme::muted(),
                ),
            ],
        );
        text.field(label("tail"), num(log.tail_lsn));
        text.field(label("trim point"), num(log.trim_point));
        text.field(label("retained"), num(log.retained));
        text.field(
            label("snapshot"),
            snapshot_to_tail(view.snapshot_to_tail(log)),
        );
        text.field(
            label("sequencer"),
            log.sequencer
                .map_or_else(|| Span::raw("-"), generational_span),
        );
        text.field(
            label("nodeset"),
            Itertools::intersperse(log.nodeset.iter().map(|n| node_span(*n)), Span::raw(" "))
                .collect::<Vec<_>>(),
        );
        text.field(
            label("writable"),
            format!(
                "{} of {} · replication {}",
                log.writable_nodes
                    .map_or_else(|| "?".to_owned(), |n| n.to_string()),
                log.nodeset.len(),
                log.replication.as_deref().unwrap_or("-")
            ),
        );
        if log.sealed {
            text.line(Line::styled("tail segment sealed", theme::fg(AMBER)));
        }
        let readers = self.readers_table(log);
        let chain = chain_view(view, log, inner.width.saturating_sub(2));
        let [info, lane, readers_area, rate, lag] = Layout::vertical([
            Constraint::Length(text.height() + 1),
            Constraint::Length(chain.len() as u16 + 1),
            Constraint::Length(readers.height()),
            Constraint::Fill(1),
            Constraint::Fill(1),
        ])
        .areas(inner);
        text.render(frame, pad(info), &mut self.wraps);
        frame.render_widget(Paragraph::new(chain), pad(lane));
        self.panes.push(inside(readers_area));
        frame.render_widget(readers, readers_area);
        self.draw_series(
            frame,
            rate,
            "appends/s",
            self.history.tails.get(&log.id),
            Shown::Rate,
            BLUE,
        );
        self.draw_series(
            frame,
            lag,
            "slowest reader behind",
            self.history.reader_lag.get(&log.id),
            Shown::Value,
            AMBER,
        );
    }

    /// The log's read streams, with how long the dashboard has seen each in its state.
    fn readers_table(&self, log: &LogView) -> RichTable {
        let rows = log
            .readers
            .iter()
            .map(|r| {
                let since = self
                    .history
                    .reader_since
                    .get(&reader_key(log.id, r))
                    .map(|(_, at)| {
                        short_duration(self.now().saturating_duration_since(*at).as_secs() as i64)
                    });
                let state_style = match r.phase() {
                    ReaderPhase::Reading => theme::muted(),
                    ReaderPhase::Switching => theme::fg(AMBER),
                    ReaderPhase::AwaitingSeal | ReaderPhase::Sealing => theme::fg(RED),
                };
                let read_rate = self
                    .history
                    .reader_bytes
                    .get(&reader_key(log.id, r))
                    .and_then(|s| s.rates().last().copied());
                vec![
                    Line::from(node_span(r.node)),
                    Line::styled(reader_owner(log, r), theme::muted()),
                    Line::styled(r.state.clone(), state_style),
                    Line::raw(
                        r.read_pointer
                            .map_or_else(|| "-".to_owned(), |p| p.to_string()),
                    ),
                    Line::raw(r.behind.map_or_else(|| "-".to_owned(), |b| b.to_string())),
                    Line::raw(read_rate.map_or_else(|| "-".to_owned(), human_bytes_rate)),
                    Line::styled(since.unwrap_or_else(|| "-".to_owned()), theme::muted()),
                ]
            })
            .collect();
        RichTable {
            title: vec![Span::styled("Readers", theme::bold())],
            header: vec!["NODE", "READER", "STATE", "AT", "BEHIND", "READS", "FOR"],
            right: vec![3, 4, 5, 6],
            rows,
            legend: None,
            sorted: None,
        }
    }

    fn draw_nodes(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let mut nodes: Vec<&NodeView> = view.nodes.iter().collect();
        self.node_sort.sort(&mut nodes);
        if self.selected_node.is_none_or(|id| view.node(id).is_none()) {
            self.selected_node = nodes.first().map(|n| n.plain());
        }
        let (list, detail) = Self::split_detail(area);
        let mut table = nodes_table(view, &nodes, true);
        table.sorted = Some(self.node_sort.sorted_by());
        let selected = self
            .selected_node
            .and_then(|id| nodes.iter().position(|n| n.plain() == id));
        self.nodes_state.select(selected);
        frame.render_stateful_widget(selectable(&table), list, &mut self.nodes_state);
        self.panes.extend([inside(list), inside(detail)]);
        list_hits::<NodeSort>(&mut self.hits, &table, list, &self.nodes_state, |i| {
            Hit::Node(nodes[i].plain())
        });

        let Some(node) = selected.map(|i| nodes[i]) else {
            return;
        };
        let block = panel(vec![
            node_span(node.plain()),
            Span::raw(" "),
            Span::styled(node.name.clone(), theme::bold()),
        ]);
        let inner = block.inner(detail);
        frame.render_widget(block, detail);
        let width = pad(inner).width;
        let label = |name: &str| Span::styled(format!("{name:<12}"), theme::muted());
        let leads = compress_ids(
            view.partitions
                .iter()
                .filter(|p| p.leader.is_some_and(|l| l.as_plain() == node.plain()))
                .map(|p| p.id),
        );
        let follows = compress_ids(
            view.partitions
                .iter()
                .filter(|p| {
                    p.replica_on(node.plain()).is_some()
                        && p.leader.is_none_or(|l| l.as_plain() != node.plain())
                })
                .map(|p| p.id),
        );
        let mut text = Detail::new(width);
        text.field(label("generation"), node.id.to_string());
        text.field(label("roles"), node.roles.join(", "));
        text.field(
            label("version"),
            node.binary_version
                .clone()
                .unwrap_or_else(|| "-".to_owned()),
        );
        let or_dash = |ids: String| if ids.is_empty() { "-".to_owned() } else { ids };
        text.field(label("leads"), or_dash(leads));
        text.field(label("follows"), or_dash(follows));
        if !node.location.is_empty() {
            text.field(label("location"), node.location.clone());
        }
        if let Some(seen) = &node.seen_versions {
            text.field(
                label("has loaded"),
                format!(
                    "nodes v{} · logs v{} · partitions v{} · schema v{}",
                    seen.nodes_config,
                    seen.logs.unwrap_or_default(),
                    seen.partition_table.unwrap_or_default(),
                    seen.schema.unwrap_or_default()
                ),
            );
        }
        if let Some(m) = &node.metadata_server {
            text.field(
                label("metadata"),
                match (&m.error, &m.raft) {
                    (Some(err), _) => err.clone(),
                    (None, Some(raft)) => format!(
                        "{} · term {} · applied {} · log {}",
                        m.status.as_deref().unwrap_or(&m.state),
                        raft.term,
                        raft.applied,
                        raft.log_length
                    ),
                    (None, None) => m.status.clone().unwrap_or_else(|| m.state.clone()),
                },
            );
        }
        text.line(Line::default());
        addresses(
            &mut text,
            "control",
            &node.ctrl_address,
            &node.ctrl_addresses,
            node.dialed_address.as_deref(),
        );
        addresses(&mut text, "fabric", &node.address, &node.addresses, None);
        servers(&mut text, node);
        if node.dialed_address.is_some() {
            text.line(vec![
                Span::styled("▸", theme::fg(BLUE).add_modifier(Modifier::BOLD)),
                Span::styled(" the address restatectl dials", theme::muted()),
            ]);
        }
        text.render(frame, pad(inner), &mut self.wraps);
    }

    /// The definitions listed in the migrations view, by name.
    fn job_group_names(&self) -> Vec<String> {
        let Some(migrations) = self.view.as_ref().and_then(|v| v.migrations.as_ref()) else {
            return Vec::new();
        };
        migrations
            .job_groups()
            .iter()
            .filter(|g| !self.unhealthy_only || !g.state().is_finished())
            .map(|g| g.name.to_owned())
            .collect()
    }

    /// The definitions listed in the registry view, by name.
    fn definition_names(&self) -> Vec<String> {
        let Some(migrations) = self.view.as_ref().and_then(|v| v.migrations.as_ref()) else {
            return Vec::new();
        };
        migrations
            .definitions(self.show_dropped)
            .iter()
            .filter(|g| !self.unhealthy_only || !g.is_complete())
            .map(|g| g.definition.to_owned())
            .collect()
    }

    /// The jobs' progress: all of them on a bar, with their rate; a row per definition; and the
    /// selected one's details with a tile per replica.
    fn draw_migrations(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let now = view.captured_at;
        let Some(migrations) = &view.migrations else {
            return message(frame, area, "The migration jobs weren't read.");
        };
        if let Err(err) = &migrations.jobs {
            return message(
                frame,
                area,
                &format!("Can't read the migration jobs: {}", first_line(err)),
            );
        }
        let all_groups = migrations.job_groups();
        let all = JobGroup::merged(&all_groups);
        if all.jobs.is_empty() {
            return message(
                frame,
                area,
                "No migration jobs: nothing is being built or migrated, and none finished \
                 recently.",
            );
        }
        let groups: Vec<&JobGroup> = all_groups
            .iter()
            .filter(|g| !self.unhealthy_only || !g.state().is_finished())
            .collect();
        if self
            .selected_job_group
            .as_ref()
            .is_none_or(|name| !groups.iter().any(|g| g.name == name))
        {
            // the first still going, else the first
            self.selected_job_group = groups
                .iter()
                .find(|g| !g.state().is_finished())
                .or_else(|| groups.first())
                .map(|g| g.name.to_owned());
        }

        let list_height = (groups.len() as u16 + 3).min(area.height / 3).max(4);
        let [summary, list, detail] = Layout::vertical([
            Constraint::Length(5),
            Constraint::Length(list_height),
            Constraint::Fill(1),
        ])
        .areas(area);

        // all jobs: a bar, the ETA and the rate
        let [overall, rate] = if summary.width >= 110 {
            Layout::horizontal([Constraint::Fill(1), Constraint::Length(48)]).areas(summary)
        } else {
            [summary, Rect::default()]
        };
        let block = panel(mig::jobs_title(&all));
        let inner = pad(block.inner(overall));
        frame.render_widget(block, overall);
        let pct = mig::percent(all.percent());
        let mut line = mig::group_bar(&all, inner.width.saturating_sub(pct.len() as u16 + 2));
        line.spans.push(Span::raw("  "));
        line.spans
            .push(Span::styled(pct, theme::bold().fg(theme::rgb(BLUE))));
        let last = all.last_eta();
        let mut eta = Vec::new();
        if all.finished_at().is_none() {
            eta.push(Span::styled("ETA ", theme::muted()));
        }
        match (all.finished_at(), last) {
            (Some(at), _) => eta.push(Span::styled(
                format!("all done {} ago", short_duration((now - at).num_seconds())),
                theme::fg(GREEN),
            )),
            (None, Some((job, at))) => {
                eta.push(Span::styled(mig::eta_text(Some(at), now), theme::bold()));
                eta.push(Span::styled(
                    format!(
                        "  last to finish: {} on partition {} {}",
                        job.name, job.partition_id, job.plain_node_id
                    ),
                    theme::muted(),
                ));
            }
            (None, None) => eta.push(Span::styled("unknown yet", theme::muted())),
        }
        if let Some(elapsed) = all.elapsed(now) {
            let finished = all.finished_at().is_some();
            eta.push(Span::styled(
                if finished {
                    format!("  · took {}", mig::duration(elapsed))
                } else {
                    format!("  · running for {}", mig::duration(elapsed))
                },
                theme::muted(),
            ));
        }
        // by node: a replica that falls behind shows on its node
        let mut nodes = vec![Span::styled("by node  ", theme::muted())];
        for (node, jobs) in all
            .jobs
            .iter()
            .copied()
            .into_group_map_by(|j| j.node())
            .into_iter()
            .sorted_by_key(|(node, _)| *node)
        {
            let group = JobGroup {
                name: "",
                kind: "",
                jobs,
            };
            match node {
                Some(node) => nodes.push(node_span(node)),
                None => nodes.push(Span::raw("?")),
            }
            nodes.push(Span::raw(" "));
            nodes.extend(mig::group_bar(&group, 12).spans);
            nodes.push(Span::styled(
                format!(" {:<6}", mig::percent(group.percent())),
                theme::bold(),
            ));
        }
        frame.render_widget(
            Paragraph::new(vec![line, Line::from(eta), Line::from(nodes)]),
            inner,
        );
        self.panes.push(inner);
        if !rate.is_empty() {
            self.draw_rate(
                frame,
                rate,
                "Rows walked",
                "",
                &self.history.rows_walked,
                GREEN,
            );
            self.panes.push(inside(rate));
        }

        // a row per definition
        let mut table = mig::job_groups_table(&groups, &all, now, 24);
        table.title = vec![Span::styled("By definition", theme::bold())];
        let selected = self
            .selected_job_group
            .as_ref()
            .and_then(|name| groups.iter().position(|g| g.name == name));
        self.job_groups_state.select(selected);
        frame.render_stateful_widget(selectable(&table), list, &mut self.job_groups_state);
        self.panes.push(inside(list));
        row_hits(
            &mut self.hits,
            &table,
            list,
            &self.job_groups_state,
            Hit::JobGroup,
        );

        let Some(group) = selected.map(|i| groups[i]) else {
            return;
        };
        let (fields, tiles) = if detail.width >= 120 {
            let [fields, tiles] =
                Layout::horizontal([Constraint::Length(64), Constraint::Fill(1)]).areas(detail);
            (fields, tiles)
        } else {
            let [fields, tiles] =
                Layout::vertical([Constraint::Length(12), Constraint::Fill(1)]).areas(detail);
            (fields, tiles)
        };

        // the selected definition's details, and its rate
        let [text_area, rate] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(4)]).areas(fields);
        let block = panel(vec![
            Span::styled(group.name.to_owned(), theme::bold()),
            Span::styled(format!("  {}", group.kind), theme::muted()),
        ]);
        let inner = block.inner(text_area);
        frame.render_widget(block, text_area);
        let label = |name: &str| Span::styled(format!("{name:<14}"), theme::muted());
        let mut text = Detail::new(pad(inner).width);
        let pct = mig::percent(group.percent());
        let mut progress = mig::group_bar(group, 24);
        progress
            .spans
            .push(Span::styled(format!("  {pct}"), theme::bold()));
        text.field(label("progress"), progress);
        let states = [
            JobState::Failing,
            JobState::Blocked,
            JobState::Running,
            JobState::Waiting,
            JobState::Pending,
            JobState::Completed,
            JobState::Cancelled,
        ]
        .into_iter()
        .filter_map(|state| match group.count(state) {
            0 => None,
            n => Some(format!("{n} {}", state.label())),
        })
        .join(" · ");
        text.field(label("jobs"), format!("{} · {states}", group.jobs.len()));
        match (group.finished_at(), group.last_eta()) {
            (Some(at), _) => text.field(label("finished"), mig::when_text(Some(at), now)),
            (None, Some((job, at))) => text.field(
                label("eta"),
                format!(
                    "{} · last: partition {} {}",
                    mig::eta_text(Some(at), now),
                    job.partition_id,
                    job.plain_node_id
                ),
            ),
            (None, None) => text.field(label("eta"), "unknown yet"),
        }
        if let (Some(elapsed), Some(start)) = (group.elapsed(now), group.started_at()) {
            let start: chrono::DateTime<chrono::Local> = start.into();
            match group.finished_at() {
                Some(_) => text.field(
                    label("took"),
                    format!(
                        "{} · started {}",
                        mig::duration(elapsed),
                        start.format("%H:%M:%S")
                    ),
                ),
                None => text.field(
                    label("running for"),
                    Line::styled(
                        format!(
                            "{} · since {}",
                            mig::duration(elapsed),
                            start.format("%H:%M:%S")
                        ),
                        theme::fg(BLUE),
                    ),
                ),
            }
        }
        if let Some(times) = group.job_times(now) {
            text.field(
                label("per job"),
                format!(
                    "{} · slowest: partition {} {}",
                    mig::spread_text(&times),
                    times.slowest.partition_id,
                    times.slowest.plain_node_id
                ),
            );
        }
        text.field(label("rows changed"), mig::count(group.rows_changed()));
        let modes = group
            .jobs
            .iter()
            .filter_map(|j| j.mode.as_deref())
            .unique()
            .join(", ");
        if !modes.is_empty() {
            text.field(label("mode"), modes);
        }
        let blocked = group.blocked();
        if !blocked.is_empty() {
            text.field(
                label("blocked"),
                Line::styled(
                    blocked
                        .iter()
                        .map(|(reason, n)| format!("{n} {reason}"))
                        .join(", "),
                    theme::fg(AMBER),
                ),
            );
        }
        text.field(label("failures"), group.failures().to_string());
        if let Some(job) = group.last_error() {
            text.field(
                label("last error"),
                Line::styled(
                    format!(
                        "partition {} {} {}: {}",
                        job.partition_id,
                        job.plain_node_id,
                        mig::when_text(job.last_error_at, now),
                        job.last_error.as_deref().unwrap_or_default()
                    ),
                    theme::fg(RED),
                ),
            );
        }
        self.panes.push(inside(text_area));
        text.render(frame, pad(inner), &mut self.wraps);
        let series = self.history.rows_changed.get(group.name);
        let empty = Series::default();
        self.draw_rate(
            frame,
            rate,
            "Rows changed",
            "",
            series.unwrap_or(&empty),
            BLUE,
        );
        self.panes.push(inside(rate));

        // a tile per replica's job
        let mut jobs = group.jobs.clone();
        let block = panel(vec![
            Span::styled("Replicas", theme::bold()),
            Span::styled(
                format!("  {} jobs, by partition", jobs.len()),
                theme::muted(),
            ),
        ]);
        let inner = pad(block.inner(tiles));
        frame.render_widget(block, tiles);
        // the ones still going first when they don't all fit
        if Tiles::of_jobs(&jobs).height(inner.width) > inner.height {
            jobs.sort_by(|a, b| {
                (a.state().is_finished(), a.percent() as u64)
                    .cmp(&(b.state().is_finished(), b.percent() as u64))
            });
        }
        self.panes.push(inner);
        frame.render_widget(Tiles::of_jobs(&jobs), inner);
    }

    /// The registries: a row per definition, and the selected one's details with a tile per
    /// replica that lists it.
    fn draw_registry(&mut self, frame: &mut Frame, area: Rect) {
        let view = self.view.as_ref().expect("drawn with a view");
        let now = view.captured_at;
        let Some(migrations) = &view.migrations else {
            return message(frame, area, "The registries weren't read.");
        };
        if let Err(err) = &migrations.registry {
            return message(
                frame,
                area,
                &format!("Can't read the registries: {}", first_line(err)),
            );
        }
        let registries = migrations.registries();
        let all_groups = migrations.definitions(self.show_dropped);
        let hidden = if self.show_dropped {
            (0, 0)
        } else {
            migrations.dropped()
        };
        if registries == 0 && all_groups.is_empty() {
            return message(
                frame,
                area,
                "No registries: no partition store was opened with indexes enabled.",
            );
        }
        let all: Vec<&DefinitionGroup> = all_groups.iter().collect();
        let groups: Vec<&DefinitionGroup> = all
            .iter()
            .copied()
            .filter(|g| !self.unhealthy_only || !g.is_complete())
            .collect();
        if self
            .selected_definition
            .as_ref()
            .is_none_or(|name| !groups.iter().any(|g| g.definition == name))
        {
            // the first still being built, else the first
            self.selected_definition = groups
                .iter()
                .find(|g| g.live().count() > 0 && !g.is_complete())
                .or_else(|| groups.first())
                .map(|g| g.definition.to_owned());
        }
        let list_height = (groups.len() as u16 + 3).min(area.height / 2).max(4);
        let [list, detail] =
            Layout::vertical([Constraint::Length(list_height), Constraint::Fill(1)]).areas(area);

        let mut table =
            mig::definitions_table(&groups, registries, 24, now, self.show_dropped, hidden);
        table.title = mig::registry_title(&all, registries, hidden);
        let selected = self
            .selected_definition
            .as_ref()
            .and_then(|name| groups.iter().position(|g| g.definition == name));
        self.definitions_state.select(selected);
        frame.render_stateful_widget(selectable(&table), list, &mut self.definitions_state);
        self.panes.push(inside(list));
        row_hits(
            &mut self.hits,
            &table,
            list,
            &self.definitions_state,
            Hit::Definition,
        );

        let Some(group) = selected.map(|i| groups[i]) else {
            return;
        };
        let (fields, tiles) = if detail.width >= 120 {
            let [fields, tiles] =
                Layout::horizontal([Constraint::Length(64), Constraint::Fill(1)]).areas(detail);
            (fields, tiles)
        } else {
            let [fields, tiles] =
                Layout::vertical([Constraint::Length(10), Constraint::Fill(1)]).areas(detail);
            (fields, tiles)
        };
        let block = panel(vec![
            Span::styled(group.definition.to_owned(), theme::bold()),
            Span::styled(format!("  {}", group.kind), theme::muted()),
        ]);
        let inner = block.inner(fields);
        frame.render_widget(block, fields);
        let label = |name: &str| Span::styled(format!("{name:<14}"), theme::muted());
        let mut text = Detail::new(pad(inner).width);
        let mut replicas = mig::definition_bar(group, 24);
        replicas.spans.push(Span::styled(
            format!(
                "  {} complete of {}",
                group.count("complete"),
                group.live().count()
            ),
            theme::bold(),
        ));
        text.field(label("replicas"), replicas);
        let statuses = group
            .entries
            .iter()
            .map(|e| e.status.as_str())
            .counts()
            .into_iter()
            .sorted()
            .map(|(status, n)| format!("{n} {status}"))
            .join(" · ");
        text.field(label("entries"), statuses);
        let ids = group.live().map(|e| e.id).unique().sorted().join(", ");
        if !ids.is_empty() {
            text.field(label("ids"), ids);
        }
        text.field(
            label("registered"),
            mig::when_text(group.live().filter_map(|e| e.registered_at).max(), now),
        );
        if group.is_complete() {
            text.field(
                label("completed"),
                mig::when_text(group.live().filter_map(|e| e.completed_at).max(), now),
            );
        }
        if let Some(times) = group.build_times() {
            text.field(
                label("build time"),
                format!(
                    "{} · slowest: partition {} {}",
                    mig::spread_text(&times),
                    times.slowest.partition_id,
                    times.slowest.plain_node_id
                ),
            );
        }
        if let Some(building) = group.building_for(now) {
            let n = group
                .entries
                .iter()
                .filter(|e| e.building_for(now).is_some())
                .count();
            text.field(
                label("building"),
                Line::styled(
                    format!("{n} replicas, the longest for {}", mig::duration(building)),
                    theme::fg(BLUE),
                ),
            );
        }
        let versions = group.versions().join(", ");
        if !versions.is_empty() {
            text.field(label("registered by"), versions);
        }
        if group.kind != "migration" {
            let mut size = format!(
                "~{} per copy · ~{} on disk",
                ByteCount::from(group.size_per_copy()),
                ByteCount::from(group.size_on_disk(None))
            );
            if self.show_dropped {
                size += &format!(
                    " · ~{} dropped",
                    ByteCount::from(group.size_on_disk(Some("dropped")))
                );
            }
            text.field(label("size"), size);
        }
        let reasons = group.drop_reasons();
        if !reasons.is_empty() {
            text.field(
                label("dropped"),
                reasons
                    .iter()
                    .map(|(reason, n)| format!("{n} {reason}"))
                    .join(", "),
            );
        }
        self.panes.push(inside(fields));
        text.render(frame, pad(inner), &mut self.wraps);

        // with `d`, the dropped entries too: they may be all that's left
        let block = panel(vec![
            Span::styled("Replicas", theme::bold()),
            Span::styled(
                format!("  {} listing it, by partition", group.entries.len()),
                theme::muted(),
            ),
        ]);
        let inner = pad(block.inner(tiles));
        frame.render_widget(block, tiles);
        self.panes.push(inner);
        let jobs = migrations.jobs.as_deref().unwrap_or_default();
        frame.render_widget(Tiles::of_entries(&group.entries, jobs), inner);
    }
}

/// The text of a detail pane, with long values wrapped under themselves.
struct Detail {
    width: u16,
    lines: Vec<Line<'static>>,
    /// the lines continuing a word wrapped from the line above, with the column it resumes at
    wraps: Vec<(usize, u16)>,
}

impl Detail {
    fn new(width: u16) -> Self {
        Self {
            width,
            lines: Vec::new(),
            wraps: Vec::new(),
        }
    }

    fn height(&self) -> u16 {
        self.lines.len() as u16
    }

    fn line(&mut self, line: impl Into<Line<'static>>) {
        self.lines.push(line.into());
    }

    /// `label` then `value`, wrapped with continuation lines starting under the value. A line
    /// breaks after a `/` in its second half where there is one, else after a space or `,`, else
    /// after a `.`, `:` or `-`, so addresses, paths and lists split where they read naturally.
    fn field(&mut self, label: impl Into<Line<'static>>, value: impl Into<Line<'static>>) {
        let label = label.into();
        let indent = label.width();
        let room = usize::from(self.width).saturating_sub(indent).max(8);
        let chars: Vec<(char, Style)> = value
            .into()
            .spans
            .iter()
            .flat_map(|span| {
                let style = span.style;
                span.content.chars().map(move |c| (c, style))
            })
            .collect();
        let mut label = Some(label.spans);
        let mut rest = chars.as_slice();
        loop {
            let take = if rest.len() <= room {
                rest.len()
            } else {
                let after = |separators: &str| {
                    rest[..room]
                        .iter()
                        .rposition(|(c, _)| separators.contains(*c))
                        .filter(|at| *at >= room / 2)
                };
                after("/")
                    .or_else(|| after(" ,"))
                    .or_else(|| after(".:-"))
                    .map_or(room, |at| at + 1)
            };
            let (head, tail) = rest.split_at(take);
            let mut spans = label
                .take()
                .unwrap_or_else(|| vec![Span::raw(" ".repeat(indent))]);
            for (style, run) in &head.iter().chunk_by(|(_, style)| *style) {
                spans.push(Span::styled(
                    run.map(|(c, _)| *c).collect::<String>(),
                    style,
                ));
            }
            self.lines.push(Line::from(spans));
            // broken within a word, rather than between two
            let blank = |c: Option<&(char, Style)>| c.is_none_or(|(c, _)| *c == ' ');
            if !blank(head.last()) && !blank(tail.first()) {
                self.wraps.push((self.lines.len(), indent as u16));
            }
            rest = tail;
            while rest.first().is_some_and(|(c, _)| *c == ' ') {
                rest = &rest[1..];
            }
            if rest.is_empty() {
                return;
            }
        }
    }

    /// Draws the text in `area`, adding to `wraps` where a word wrapped from the row above
    /// resumes.
    fn render(self, frame: &mut Frame, area: Rect, wraps: &mut Vec<Position>) {
        wraps.extend(
            self.wraps
                .iter()
                .filter(|(line, _)| *line < usize::from(area.height))
                .map(|(line, x)| Position::new(area.x + x, area.y + *line as u16)),
        );
        frame.render_widget(Paragraph::new(self.lines), area);
    }
}

/// The node's servers, as it reports them: where each is advertised and where it listens.
fn servers(text: &mut Detail, node: &NodeView) {
    text.line(Line::styled(
        "servers, as the node reports them",
        theme::bold(),
    ));
    if node.servers.is_empty() {
        text.line(Line::styled(
            "  none reported: the node couldn't be reached",
            theme::muted(),
        ));
        return;
    }
    for server in &node.servers {
        let name = match server.server.as_str() {
            "http-ingress-server" => "ingress",
            "admin-api-server" => "admin",
            "message-fabric-server" => "fabric",
            "control-server" => "control",
            "tokio-console-server" => "tokio console",
            other => other,
        };
        let label = |label: String| Span::styled(label, theme::muted());
        text.field(
            label(format!("  {name:<13}")),
            match &server.advertised {
                Some(advertised) => Span::raw(advertised.clone()),
                None => Span::styled("not advertised", theme::muted()),
            },
        );
        for (i, address) in server.listens_on.iter().enumerate() {
            let listens = if i == 0 { "listens on" } else { "" };
            text.field(label(format!("  {:<13}{listens:<11}", "")), address.clone());
        }
    }
}

/// A node's addresses of one kind: those for callers in specific locations, in the node's order
/// of preference, then the one for everyone else; `▸` marks the one restatectl dials.
fn addresses(
    text: &mut Detail,
    kind: &str,
    default: &str,
    located: &[LocatedAddress],
    dialed: Option<&str>,
) {
    let mut dialed = dialed;
    // the first entry matching what restatectl dials is the one it picked
    let mut mark = |address: &str| {
        if dialed == Some(address) {
            dialed = None;
            Span::styled("▸ ", theme::fg(BLUE).add_modifier(Modifier::BOLD))
        } else {
            Span::raw("  ")
        }
    };
    let location_width = located
        .iter()
        .filter_map(|a| a.location.as_ref().map(String::len))
        .max()
        .unwrap_or(0)
        .max(10);
    text.line(Line::styled(format!("{kind} addresses"), theme::bold()));
    let entries = located
        .iter()
        .map(|a| {
            (
                a.location.as_deref().unwrap_or("any caller"),
                a.address.as_str(),
            )
        })
        .chain([(
            if located.is_empty() {
                "any caller"
            } else {
                "otherwise"
            },
            default,
        )]);
    for (location, address) in entries {
        text.field(
            vec![
                mark(address),
                Span::styled(format!("{location:<location_width$}  "), theme::muted()),
            ],
            address.to_owned(),
        );
    }
}

/// Draws `placement` above the list when there's room for both, and returns the list's area.
fn with_placement(
    frame: &mut Frame,
    area: Rect,
    placement: PlacementBars,
    panes: &mut Vec<Rect>,
) -> Rect {
    // keep a few rows of the list in view
    if area.height < placement.height() + 6 {
        return area;
    }
    let [placement_area, list] =
        Layout::vertical([Constraint::Length(placement.height()), Constraint::Fill(1)]).areas(area);
    panes.push(inside(placement_area));
    frame.render_widget(placement, placement_area);
    list
}

/// Makes the headers of the columns a list drawn by `selectable` in `area` can be sorted by
/// (`K`) sort it, and its rows select `row(index)`.
fn list_hits<K: SortKey>(
    hits: &mut Vec<(Rect, Hit)>,
    table: &RichTable,
    area: Rect,
    state: &TableState,
    row: impl Fn(usize) -> Hit,
) {
    let selection = if state.selected().is_some() {
        Span::raw(HIGHLIGHT).width() as u16
    } else {
        0
    };
    let (headers, rows) = table.layout(area, state.offset(), selection);
    hits.extend(
        headers
            .into_iter()
            .enumerate()
            .filter(|(column, _)| K::ALL.iter().any(|key| key.column() == *column))
            .map(|(column, cell)| (cell, Hit::Column(column))),
    );
    hits.extend(rows.into_iter().map(|(rect, i)| (rect, row(i))));
}

/// The rows of a list drawn by `selectable` in `area` select `row(index)`.
fn row_hits(
    hits: &mut Vec<(Rect, Hit)>,
    table: &RichTable,
    area: Rect,
    state: &TableState,
    row: impl Fn(usize) -> Hit,
) {
    let selection = if state.selected().is_some() {
        Span::raw(HIGHLIGHT).width() as u16
    } else {
        0
    };
    let (_, rows) = table.layout(area, state.offset(), selection);
    hits.extend(rows.into_iter().map(|(rect, i)| (rect, row(i))));
}

/// A view that has nothing to show but `text`.
fn message(frame: &mut Frame, area: Rect, text: &str) {
    frame.render_widget(
        Paragraph::new(Line::styled(text.to_owned(), theme::muted()))
            .centered()
            .wrap(Wrap { trim: true }),
        Rect {
            y: area.y + area.height / 3,
            height: 3.min(area.height),
            ..area
        },
    );
}

/// The migrations view's tab: the unfinished jobs, amber when some are failing or held back.
fn migrations_title(view: &ClusterView) -> Line<'static> {
    // `-` unless read: a server without the table, e.g. an older one, has nothing complete
    let groups = view
        .migrations
        .as_ref()
        .filter(|m| m.jobs.is_ok())
        .map(|m| m.job_groups());
    let all = groups.as_deref().map(JobGroup::merged);
    let count = match &all {
        None => Span::styled(" -", theme::muted()),
        Some(all) => {
            let unfinished = all.jobs.iter().filter(|j| !j.state().is_finished()).count();
            let failing = all.count(JobState::Failing);
            let blocked = all.count(JobState::Blocked);
            if failing > 0 {
                Span::styled(format!(" {failing}✗/{unfinished}"), theme::fg(RED))
            } else if blocked > 0 {
                Span::styled(format!(" {blocked}▲/{unfinished}"), theme::fg(AMBER))
            } else if unfinished > 0 {
                Span::styled(
                    format!(" {unfinished} {}", mig::percent(all.percent())),
                    theme::fg(BLUE),
                )
            } else {
                Span::styled(" ✓", theme::fg(GREEN))
            }
        }
    };
    Line::from(vec![Span::raw(" Migrations"), count, Span::raw(" ")])
}

/// The registry view's tab: how many definitions, and how many aren't complete everywhere.
fn registry_title(view: &ClusterView) -> Line<'static> {
    let count = match view
        .migrations
        .as_ref()
        .filter(|m| m.registry.is_ok())
        .map(|m| m.definitions(false))
    {
        None => Span::styled(" -", theme::muted()),
        Some(groups) => {
            let building = groups
                .iter()
                .filter(|g| g.live().count() > 0 && !g.is_complete())
                .count();
            if building > 0 {
                Span::styled(format!(" {building}/{}", groups.len()), theme::fg(BLUE))
            } else {
                Span::styled(format!(" {}", groups.len()), theme::muted())
            }
        }
    };
    Line::from(vec![Span::raw(" Registry"), count, Span::raw(" ")])
}

/// The inside of a panel drawn in `area`.
fn inside(area: Rect) -> Rect {
    area.inner(Margin::new(1, 1))
}

fn filter_partitions(view: &ClusterView, unhealthy_only: bool) -> Vec<&PartitionView> {
    view.partitions
        .iter()
        .filter(|p| !unhealthy_only || p.health != PartitionHealth::Healthy)
        .collect()
}

fn filter_logs<'a>(
    view: &'a ClusterView,
    findings: &[Finding],
    unhealthy_only: bool,
) -> Vec<&'a LogView> {
    view.logs
        .iter()
        .filter(|l| {
            !unhealthy_only
                || findings
                    .iter()
                    .any(|f| f.subject == Subject::Log(l.id) && f.severity > Severity::Info)
        })
        .collect()
}

/// The newest `width` values, padded with absent bars on the left so the latest sits at the
/// right edge and the chart scrolls left as samples come in.
fn right_anchored(values: &[u64], width: u16) -> Vec<Option<u64>> {
    let width = usize::from(width);
    let shown = &values[values.len().saturating_sub(width)..];
    std::iter::repeat_n(None, width - shown.len())
        .chain(shown.iter().copied().map(Some))
        .collect()
}

fn selectable(table: &RichTable) -> ratatui::widgets::Table<'static> {
    table
        .table()
        .row_highlight_style(
            Style::new()
                .bg(theme::rgb(theme::TRACK))
                .add_modifier(Modifier::BOLD),
        )
        .highlight_symbol(HIGHLIGHT)
}

/// Keeps the columns `keep` of `table`.
fn narrow(mut table: RichTable, keep: &[usize]) -> RichTable {
    table.header = keep.iter().map(|i| table.header[*i]).collect();
    table.rows = table
        .rows
        .into_iter()
        .map(|row| {
            keep.iter()
                .map(|i| row.get(*i).cloned().unwrap_or_default())
                .collect()
        })
        .collect();
    table.right = keep
        .iter()
        .enumerate()
        .filter(|(_, i)| table.right.contains(i))
        .map(|(at, _)| at)
        .collect();
    table
}

fn pad(area: Rect) -> Rect {
    Rect {
        x: area.x + 1,
        width: area.width.saturating_sub(2),
        ..area
    }
}

fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or_default()
}

/// What a chart shows, and how its current value reads.
#[derive(Clone, Copy)]
enum Shown {
    /// increase per second, e.g. records
    Rate,
    /// increase per second of a size in bytes
    BytesRate,
    /// the sampled value itself
    Value,
}

/// The snapshot's LSN, and how many bytes of log lie between it and the tail when known, or at
/// least lie when the tail isn't.
fn snapshot_to_tail(snapshot: Option<SnapshotToTail>) -> Vec<Span<'static>> {
    let Some(SnapshotToTail {
        snapshot_lsn,
        bytes,
    }) = snapshot
    else {
        return vec![Span::raw("-")];
    };
    let mut spans = vec![Span::raw(snapshot_lsn.to_string())];
    if let Some(SnapshotBytes { bytes, unapplied }) = bytes {
        spans.push(Span::styled("  · ", theme::muted()));
        if unapplied.is_none() {
            spans.push(Span::styled("at least ", theme::muted()));
        }
        spans.push(Span::raw(ByteCount::from(bytes).to_string()));
        spans.push(Span::styled(" to the tail", theme::muted()));
        if let Some(unapplied) = unapplied.filter(|u| *u > 0) {
            spans.push(Span::styled(
                format!(" (+{unapplied} records)"),
                theme::muted(),
            ));
        }
    }
    spans
}

/// `1234` → `1.2 KiB/s`
fn human_bytes_rate(rate: u64) -> String {
    format!("{}/s", ByteCount::from(rate))
}

/// `1234` → `1.2k/s`
fn human_rate(rate: u64) -> String {
    match rate {
        r if r >= 1_000_000 => format!("{:.1}M/s", r as f64 / 1_000_000.0),
        r if r >= 1_000 => format!("{:.1}k/s", r as f64 / 1_000.0),
        r => format!("{r}/s"),
    }
}

fn draw_help(frame: &mut Frame, area: Rect, live: bool) {
    let rows = [
        ("q, Esc, Ctrl-C", "quit"),
        ("Tab, →, l / Shift-Tab, ←, h", "next / previous view"),
        (
            "1 … 7",
            "overview, partitions, logs, nodes, findings, migrations, registry",
        ),
        ("↑ ↓, j k, PgUp PgDn, g G", "select / scroll"),
        (
            "Enter",
            "overview: list the findings; findings: open the selected one",
        ),
        (
            "u",
            "only partitions, logs and migrations that need attention",
        ),
        (
            "s / S",
            "sort the list by its next column / reverse the order",
        ),
        ("d", "registry: show or hide the dropped entries"),
        ("r", "refresh now"),
        (
            "click",
            "a view, a row, a tile, a key below; a header sorts",
        ),
        (
            "drag, double-click",
            "copy the text selected, the word clicked",
        ),
        (
            "Shift-drag",
            "select with the terminal instead (iTerm2: Option-drag)",
        ),
    ];
    let mut lines = vec![Line::default()];
    // a dump doesn't refresh
    for (keys, what) in rows.into_iter().filter(|(keys, _)| live || *keys != "r") {
        lines.push(Line::from(vec![
            Span::styled(format!("  {keys:<30}"), theme::bold()),
            Span::styled(format!("{what}  "), theme::muted()),
        ]));
    }
    lines.push(Line::default());
    lines.push(Line::styled(
        "  Partition tiles: color = health, left edge = leader's node.",
        theme::muted(),
    ));
    lines.push(Line::styled(
        "  Rates are measured between refreshes.",
        theme::muted(),
    ));
    lines.push(Line::styled(
        "  Copying asks the terminal (OSC 52); in tmux, it needs set-clipboard on.  ",
        theme::muted(),
    ));
    let height = lines.len() as u16 + 2;
    let width = lines.iter().map(Line::width).max().unwrap_or(0) as u16 + 2;
    let popup = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width: width.min(area.width),
        height: height.min(area.height),
    };
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(lines).block(panel(vec![Span::styled("Keys", theme::bold())])),
        popup,
    );
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::buffer::Buffer;
    use ratatui::widgets::Widget;

    use restate_types::PlainNodeId;

    use super::*;
    use crate::observe::tests::{cluster_that_lost_a_node, snapshot_of_a_cluster_being_restored};
    use crate::tui::to_ansi;
    use crate::tui::widgets::metadata_table;

    fn text(buffer: &Buffer) -> String {
        buffer.content().iter().map(|c| c.symbol()).collect()
    }

    /// Every view of the dashboard, and the inline tables, render at wide and cramped sizes.
    #[test]
    fn every_view_renders_at_any_size() {
        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        for _ in 0..2 {
            let view = cluster_that_lost_a_node();
            let findings = analyze(&view);
            app.update(Ok((view, findings)));
        }

        for (width, height) in [(180, 50), (100, 30), (60, 16), (20, 5)] {
            for tab in TABS {
                app.tab = tab;
                app.show_help = tab == Tab::Findings;
                let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
                terminal.draw(|frame| app.draw(frame)).unwrap();
                let screen = text(terminal.backend().buffer());
                if width >= 100 {
                    assert!(screen.contains("CRITICAL"), "{screen}");
                    match tab {
                        Tab::Partitions => assert!(screen.contains("unavailable")),
                        Tab::Logs => {
                            assert!(screen.contains("down"));
                            // without snapshots, the log's details say so, without bytes
                            assert!(!screen.contains("to the tail"), "{screen}");
                        }
                        Tab::Nodes => assert!(screen.contains("dead")),
                        _ => {}
                    }
                }
            }
        }

        let view = app.view.as_ref().unwrap();
        let partitions: Vec<_> = view.partitions.iter().collect();
        for table in [
            metadata_table(view),
            replicas_table(&partitions, true, view.captured_at),
            partitions_table(view, &view.partitions, true),
            logs_table(view, &view.logs),
        ] {
            let area = Rect::new(0, 0, table.width(), table.height());
            let mut buffer = Buffer::empty(area);
            table.render(area, &mut buffer);
            assert!(!to_ansi(&buffer).is_empty());
        }
    }

    /// A cluster that is restored from partition snapshots shows how far it is, in the
    /// overview and for each replica, at wide and cramped sizes.
    #[test]
    fn a_restore_shows_how_far_it_is() {
        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        let view = ClusterView::build(snapshot_of_a_cluster_being_restored());
        let findings = analyze(&view);
        app.update(Ok((view, findings)));
        app.selected_partition = Some(3);

        for (width, height) in [(180, 50), (100, 30), (60, 16), (20, 5)] {
            for tab in TABS {
                app.tab = tab;
                let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
                terminal.draw(|frame| app.draw(frame)).unwrap();
                let screen = text(terminal.backend().buffer());
                match (width, tab) {
                    (180, Tab::Overview) => {
                        for expected in [
                            "Restore  from s3://backups/prod (cluster prod)",
                            "2 downloading",
                            "1 partition can't be restored",
                            "2 restoring",
                        ] {
                            assert!(screen.contains(expected), "'{expected}' in:\n{screen}");
                        }
                    }
                    (180, Tab::Partitions) => {
                        for expected in ["restoring", "downloading snapshot 40%"] {
                            assert!(screen.contains(expected), "'{expected}' in:\n{screen}");
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Long values continue under themselves, breaking after path separators first, and note
    /// where they break within a word.
    #[test]
    fn long_values_wrap_under_themselves() {
        let text = |detail: &Detail| {
            detail
                .lines
                .iter()
                .map(|l| {
                    l.spans
                        .iter()
                        .map(|s| s.content.as_ref())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
        };
        let mut detail = Detail::new(30);
        detail.field(
            "listens on ",
            "unix:/var/lib/restate/restate-data/node-1/fabric.sock",
        );
        assert_eq!(
            text(&detail),
            [
                "listens on unix:/var/lib/",
                "           restate/restate-",
                "           data/node-1/",
                "           fabric.sock",
            ]
        );
        assert_eq!(detail.wraps, [(1, 11), (2, 11), (3, 11)]);

        // what fits stays on one line, and a break between words isn't within one
        let mut detail = Detail::new(20);
        detail.field("tail ", "4190045");
        detail.field("roles ", "partitions ingress admin");
        assert_eq!(
            text(&detail),
            ["tail 4190045", "roles partitions ", "      ingress admin"]
        );
        assert!(detail.wraps.is_empty());
    }

    /// `s` orders a list by its next key and `S` reverses it; the selection stays on its item.
    #[test]
    fn sort_keys_reorder_the_lists() {
        let key = |c| KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
        let mut app = App::new(Options {
            tab: Tab::Partitions,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        let view = cluster_that_lost_a_node();
        let findings = analyze(&view);
        app.update(Ok((view, findings)));

        let ids = |app: &App| app.partitions().iter().map(|p| p.id).collect::<Vec<_>>();
        assert_eq!(ids(&app), [0, 1, 2]);
        app.selected_partition = Some(0);
        app.on_key(key('s'));
        // by health: the unavailable ones first
        assert_eq!(ids(&app), [1, 2, 0]);
        app.on_key(key('S'));
        assert_eq!(ids(&app), [0, 2, 1]);
        assert_eq!(app.selected_partition, Some(0));

        app.tab = Tab::Nodes;
        app.on_key(key('s'));
        // by status: the dead node first
        assert_eq!(app.nodes()[0].plain(), PlainNodeId::new(3));
    }

    /// Enter lists the findings from the overview, and opens the selected finding's subject.
    #[test]
    fn enter_opens_the_selected_finding() {
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        let view = cluster_that_lost_a_node();
        let findings = analyze(&view);
        app.update(Ok((view, findings)));

        app.on_key(key(KeyCode::Enter));
        assert!(app.tab == Tab::Findings);

        // the first log finding, wherever it is in the list
        let at = app
            .findings
            .iter()
            .position(|f| matches!(f.subject, Subject::Log(_)))
            .unwrap();
        for _ in 0..at {
            app.on_key(key(KeyCode::Down));
        }
        let Subject::Log(log) = app.findings[at].subject else {
            unreachable!()
        };
        app.on_key(key(KeyCode::Enter));
        assert!(app.tab == Tab::Logs);
        assert_eq!(app.selected_log, Some(log));

        // Enter does nothing outside the overview and the findings
        app.on_key(key(KeyCode::Enter));
        assert!(app.tab == Tab::Logs);
    }

    /// Clicks select, sort, switch views and open findings; drags and double-clicks copy, and
    /// what's clickable lines up with what's drawn.
    #[test]
    fn mouse_selects_sorts_and_copies() {
        use MouseButton::Left;

        fn mouse(app: &mut App, kind: MouseEventKind, at: Position) -> Action {
            app.on_mouse(MouseEvent {
                kind,
                column: at.x,
                row: at.y,
                modifiers: KeyModifiers::NONE,
            })
        }
        fn click(app: &mut App, at: Position) -> Action {
            mouse(app, MouseEventKind::Down(Left), at);
            mouse(app, MouseEventKind::Up(Left), at)
        }
        fn redraw(app: &mut App) {
            let mut terminal = Terminal::new(TestBackend::new(180, 50)).unwrap();
            terminal.draw(|frame| app.draw(frame)).unwrap();
        }
        fn row(app: &App, area: Rect) -> String {
            (area.left()..area.right())
                .map(|x| app.screen[(x, area.y)].symbol())
                .collect()
        }
        fn find(app: &App, text: &str) -> Position {
            let area = app.screen.area;
            area.rows()
                .find_map(|line| {
                    let cells: Vec<&str> = (area.left()..area.right())
                        .map(|x| app.screen[(x, line.y)].symbol())
                        .collect();
                    (0..cells.len())
                        .find(|at| cells[*at..].concat().starts_with(text))
                        .map(|at| Position::new(at as u16, line.y))
                })
                .unwrap()
        }
        fn hit(app: &App, wanted: Hit) -> Rect {
            app.hits.iter().find(|(_, hit)| *hit == wanted).unwrap().0
        }
        fn center(area: Rect) -> Position {
            Position::new(area.x + area.width / 2, area.y)
        }
        fn click_on(app: &mut App, wanted: Hit) -> Action {
            let at = center(hit(app, wanted));
            click(app, at)
        }

        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        let view = cluster_that_lost_a_node();
        let findings = analyze(&view);
        app.update(Ok((view, findings)));
        redraw(&mut app);

        // a double-click copies the word, a drag what it covers, and both say so
        let verdict = find(&app, "CRITICAL");
        assert_eq!(click(&mut app, verdict), Action::None);
        assert_eq!(
            click(&mut app, verdict),
            Action::Copy("CRITICAL".to_owned())
        );
        mouse(&mut app, MouseEventKind::Down(Left), verdict);
        let end = Position::new(verdict.x + 7, verdict.y);
        mouse(&mut app, MouseEventKind::Drag(Left), end);
        assert_eq!(
            mouse(&mut app, MouseEventKind::Up(Left), end),
            Action::Copy("CRITICAL".to_owned())
        );
        let mut terminal = Terminal::new(TestBackend::new(180, 50)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let shown = terminal.backend().buffer();
        assert!(
            shown[(verdict.x, verdict.y)]
                .modifier
                .contains(Modifier::REVERSED)
        );
        assert!(text(shown).contains("copied CRITICAL"));

        // a partition's tile opens it
        click_on(&mut app, Hit::Partition(1));
        assert!(app.tab == Tab::Partitions);
        assert_eq!(app.selected_partition, Some(1));
        redraw(&mut app);

        // a header sorts by its column, again reverses; it's under the header's name
        assert!(row(&app, hit(&app, Hit::Column(2))).contains("LEADER"));
        let ids = |app: &App| app.partitions().iter().map(|p| p.id).collect::<Vec<_>>();
        let health = center(hit(&app, Hit::Column(1)));
        click(&mut app, health);
        assert_eq!(ids(&app), [1, 2, 0]);
        redraw(&mut app);
        click(&mut app, health);
        assert_eq!(ids(&app), [0, 2, 1]);
        redraw(&mut app);

        // a row selects its partition, the wheel moves on
        let second = hit(&app, Hit::Partition(2));
        click(&mut app, center(second));
        assert_eq!(app.selected_partition, Some(2));
        redraw(&mut app);
        assert!(
            row(&app, second).starts_with("▶ 2"),
            "{}",
            row(&app, second)
        );
        mouse(&mut app, MouseEventKind::ScrollDown, center(second));
        assert_eq!(app.selected_partition, Some(1));

        // views and the footer's keys
        let nodes = hit(&app, Hit::Tab(Tab::Nodes));
        assert!(row(&app, nodes).contains("Nodes"));
        click(&mut app, center(nodes));
        assert!(app.tab == Tab::Nodes);
        redraw(&mut app);
        click_on(&mut app, Hit::Key(KeyCode::Char('?')));
        assert!(app.show_help);
        click(&mut app, Position::new(0, 0));
        assert!(!app.show_help);

        // a finding on the overview selects it in the findings, a second click opens it
        app.tab = Tab::Overview;
        redraw(&mut app);
        let (at, partition) = app
            .findings
            .iter()
            .enumerate()
            .find_map(|(at, f)| match f.subject {
                Subject::Partition(id) => Some((at, id)),
                _ => None,
            })
            .unwrap();
        click_on(&mut app, Hit::Finding(at));
        assert!(app.tab == Tab::Findings);
        assert_eq!(app.selected_finding, at);
        redraw(&mut app);
        click_on(&mut app, Hit::Finding(at));
        assert!(app.tab == Tab::Partitions);
        assert_eq!(app.selected_partition, Some(partition));
    }

    /// A dump shows as a snapshot: its header says when it was taken, its samples give the
    /// rates, and nothing refreshes.
    #[test]
    fn dumps_show_as_snapshots() {
        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        app.replay(crate::observe::dump::dump_of_large_cluster().views());
        let mut terminal = Terminal::new(TestBackend::new(200, 56)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let screen = text(terminal.backend().buffer());
        assert!(screen.contains("snapshot taken"), "{screen}");
        assert!(screen.contains("5 samples over 4s"), "{screen}");
        // 256 logs, 50 records a second each
        assert!(screen.contains("Appends  12.8k/s"), "{screen}");
        assert!(!screen.contains("refresh"), "{screen}");

        // every reader reads them, 100 bytes each: a log's details tell who reads and how fast,
        // and a partition's details chart what its leader reads
        let per_second = human_bytes_rate(5_000);
        app.tab = Tab::Logs;
        app.selected_log = Some(0);
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let screen = text(terminal.backend().buffer());
        assert!(screen.contains("N1    leader"), "{screen}");
        assert!(screen.contains("N13   follower"), "{screen}");
        assert!(screen.contains(&per_second), "{screen}");
        // and how much of the log lies between the partition's snapshot and the tail
        let since_snapshot = ByteCount::from(120 * 120_000_u64);
        assert!(
            screen.contains(&format!("{since_snapshot} to the tail")),
            "{screen}"
        );
        app.tab = Tab::Partitions;
        app.selected_partition = Some(0);
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let screen = text(terminal.backend().buffer());
        assert!(screen.contains("leader reads"), "{screen}");
        assert!(screen.contains(&per_second), "{screen}");
    }

    /// A migrations tab shows `-` where its table couldn't be read, as from a server without it,
    /// not that everything is complete. With `d`, a definition whose entries were all dropped
    /// shows them in its replicas' tiles.
    #[test]
    fn migration_tabs_show_what_was_read() {
        use crate::observe::migrations::MigrationsView;
        use crate::observe::tests::{large_cluster, migrations_of};

        let content =
            |line: Line| -> String { line.spans.iter().map(|s| s.content.as_ref()).collect() };
        let mut view = large_cluster();
        view.migrations = Some(MigrationsView {
            jobs: Err("no such table".to_owned()),
            registry: Err("no such table".to_owned()),
        });
        assert_eq!(
            (
                content(migrations_title(&view)),
                content(registry_title(&view))
            ),
            (" Migrations - ".to_owned(), " Registry - ".to_owned())
        );

        // an index whose live entries are gone: only those an earlier build dropped are left
        let mut migrations = migrations_of(&view);
        let rows = migrations.registry.as_mut().unwrap();
        let gone = rows
            .iter()
            .find(|r| r.status == "dropped")
            .unwrap()
            .definition
            .clone();
        rows.retain(|r| r.definition != gone || r.status == "dropped");
        let replicas = rows.iter().filter(|r| r.definition == gone).count();
        view.migrations = Some(migrations);
        let mut app = App::new(Options {
            tab: Tab::Registry,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        app.view = Some(view);
        app.show_dropped = true;
        app.selected_definition = Some(gone);
        let mut terminal = Terminal::new(TestBackend::new(200, 56)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let screen = text(terminal.backend().buffer());
        assert!(
            screen.contains(&format!("Replicas  {replicas} listing it")),
            "{screen}"
        );
    }

    /// A 20-node, 256-partition cluster renders in every view, inline and in the dashboard,
    /// with a minute of history behind the dashboard's charts.
    #[test]
    fn large_cluster_renders() {
        use crate::observe::tests::{large_cluster, migrations_of};
        use crate::tui::views;

        let mut app = App::new(Options {
            tab: Tab::Overview,
            interval: Duration::from_secs(1),
            unhealthy_only: false,
            partition_sort: PartitionSort::Partition,
        });
        // a minute of samples: tails and applied LSNs move on, N12 catches up
        let mut view = large_cluster();
        view.migrations = Some(migrations_of(&view));
        let start = Instant::now() - Duration::from_secs(61);
        for second in 0..60u64 {
            for log in &mut view.logs {
                let rate = 40 + (u64::from(log.id) * 7 + second * 5) % 90;
                log.tail_lsn = log.tail_lsn.map(|t| t + rate);
                for reader in &mut log.readers {
                    reader.behind = reader.behind.map(|b| b.saturating_sub(b / 30));
                }
            }
            for p in &mut view.partitions {
                let rate = 30 + (u64::from(p.id) * 11 + second * 3) % 70;
                for r in &mut p.replicas {
                    r.applied_lsn = r.applied_lsn.map(|a| a + rate);
                    r.lag = r.lag.map(|l| l.saturating_sub(l / 25));
                }
            }
            app.history
                .record(&view, start + Duration::from_secs(second));
        }
        let findings = analyze(&view);
        app.view = Some(view);
        app.findings = findings;
        app.updated_at = Some(Instant::now());

        let view = app.view.as_ref().unwrap();
        let findings = &app.findings;
        let partitions: Vec<_> = view.partitions.iter().collect();
        let logs: Vec<_> = view.logs.iter().collect();
        let mut frames: Vec<(String, Vec<String>)> = vec![
            (
                "status".to_owned(),
                views::status(view, findings, false, 180).into_lines(),
            ),
            (
                "status --extra".to_owned(),
                views::status(view, findings, true, 180).into_lines(),
            ),
            (
                "partitions list".to_owned(),
                views::partitions(
                    view,
                    &partitions,
                    findings,
                    Some(&PartitionPlacement::of(view, &partitions)),
                    false,
                    false,
                    180,
                )
                .into_lines(),
            ),
            (
                "partitions list --replicas 0-15".to_owned(),
                views::partitions(view, &partitions[..16], &[], None, true, false, 180)
                    .into_lines(),
            ),
            (
                "logs list".to_owned(),
                views::logs(
                    view,
                    &logs,
                    findings,
                    Some(&LogPlacement::of(view, &logs)),
                    180,
                )
                .into_lines(),
            ),
        ];
        assert!(frames[0].1.iter().any(|l| l.contains("CRITICAL")));
        // the inline tables of `partitions migrations -r` and `partitions registry -r`
        let migrations = view.migrations.as_ref().unwrap();
        let groups = migrations.job_groups();
        let all = JobGroup::merged(&groups);
        let definitions = migrations.definitions(true);
        let entries: Vec<_> = definitions[0].entries.clone();
        for table in [
            mig::job_groups_table(
                &groups.iter().collect::<Vec<_>>(),
                &all,
                view.captured_at,
                30,
            ),
            mig::jobs_table(&all.jobs[..50], view.captured_at, 20),
            mig::definitions_table(
                &definitions.iter().collect::<Vec<_>>(),
                700,
                30,
                view.captured_at,
                true,
                (0, 0),
            ),
            mig::entries_table(&entries[..50], view.captured_at, true),
        ] {
            let mut page = views::Page::new(180);
            page.table(table);
            assert!(page.into_lines().len() > 5);
        }

        // a partition N12 catches up on, whose log has older segments
        let catching_up = view
            .partitions
            .iter()
            .find(|p| {
                p.replica_on(PlainNodeId::new(12)).is_some()
                    && p.log_id
                        .and_then(|l| view.logs.iter().find(|log| log.id == l))
                        .is_some_and(|l| l.segments > 1)
            })
            .unwrap()
            .id;
        app.selected_partition = Some(catching_up);
        app.selected_log = Some(catching_up);
        app.selected_node = Some(PlainNodeId::new(1));
        app.partition_sort = Sorting::new(PartitionSort::Lag);
        app.node_sort = Sorting::new(NodeSort::Leaders);
        app.selected_finding = 2;
        for tab in TABS {
            app.tab = tab;
            let mut terminal = Terminal::new(TestBackend::new(200, 56)).unwrap();
            terminal.draw(|frame| app.draw(frame)).unwrap();
            let name = match tab {
                Tab::Overview => "dashboard: overview",
                Tab::Partitions => "dashboard: partitions",
                Tab::Logs => "dashboard: logs",
                Tab::Nodes => "dashboard: nodes",
                Tab::Findings => "dashboard: findings",
                Tab::Migrations => "dashboard: migrations",
                Tab::Registry => "dashboard: registry",
            };
            frames.push((name.to_owned(), to_ansi(terminal.backend().buffer())));
        }

        assert!(frames.iter().all(|(_, lines)| !lines.is_empty()));
        // the selected node's addresses, by location, and the one restatectl dials
        let nodes = frames[8].1.join("\n");
        assert!(nodes.contains("eu-west-1.az1"));
        assert!(nodes.contains("the address restatectl dials"));
        // N1 runs every server, and the nodes are sorted by the partitions they lead
        assert!(nodes.contains("listens on"));
        assert!(nodes.contains("LEADS ▼"));
        // the jobs' progress by definition, the slowest last to finish, a failing one's error
        let migrations = frames[10].1.join("\n");
        for text in [
            "service_stats/1",
            "ETA",
            "last to finish",
            "failing",
            "Replicas",
            "running for",
        ] {
            assert!(migrations.contains(text), "{text}: {migrations}");
        }
        // without the dropped entries until `d`, with the build time of each definition
        let registry = frames[11].1.join("\n");
        for text in [
            "entry_by_created/1",
            "complete of",
            "BUILD TIME",
            "so far",
            "entries hidden",
            "SIZE/COPY",
            "per copy",
            "on disk",
        ] {
            assert!(registry.contains(text), "{text}: {registry}");
        }
        assert!(!registry.contains("not-enabled"), "{registry}");
        app.tab = Tab::Registry;
        app.on_key(KeyEvent::new(KeyCode::Char('d'), KeyModifiers::NONE));
        let mut terminal = Terminal::new(TestBackend::new(200, 56)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let registry = text(terminal.backend().buffer());
        assert!(registry.contains("not-enabled") && registry.contains("DROPPED"));
        assert!(!registry.contains("entries hidden"), "{registry}");

        // a double-click copies a wrapped socket path whole
        app.tab = Tab::Nodes;
        let mut terminal = Terminal::new(TestBackend::new(200, 56)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        let area = app.screen.area;
        let unix = area
            .positions()
            .find(|at| {
                (at.x..at.x.saturating_add(5).min(area.right()))
                    .map(|x| app.screen[(x, at.y)].symbol())
                    .collect::<String>()
                    == "unix:"
            })
            .unwrap();
        assert_eq!(
            token_at(&app.screen, app.pane_at(unix), &app.wraps, unix).as_deref(),
            Some("unix:/var/lib/restate/restate-data/prod-eu-1-01/fabric.sock")
        );
    }
}
