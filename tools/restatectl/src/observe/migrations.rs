// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The partition stores' background migrations: the jobs building indexes and running one-time
//! migrations (`migration_jobs`), and what each replica's registry holds (`registry`). A job
//! leads to its registry entry's status, but the two are read from separate snapshots of a
//! replica and shown apart.

use std::collections::{BTreeMap, HashMap, VecDeque};

use chrono::{DateTime, TimeDelta, Utc};
use itertools::Itertools;
use serde::Serialize;
use serde::de::DeserializeOwned;

use restate_types::PlainNodeId;

use super::sql::{MigrationJobRow, RegistryRow, Tables};

/// The jobs and registries, each as read or why it couldn't be.
#[derive(Clone, Debug)]
pub struct MigrationsView {
    pub jobs: Result<Vec<MigrationJobRow>, String>,
    pub registry: Result<Vec<RegistryRow>, String>,
}

impl MigrationsView {
    /// Decodes the tables, unless neither was read.
    pub fn parse(tables: &Tables) -> Option<Self> {
        if !tables.contains_key("migration_jobs") && !tables.contains_key("registry") {
            return None;
        }
        Some(Self {
            jobs: decode(tables, "migration_jobs"),
            registry: decode(tables, "registry"),
        })
    }

    /// Each replica's latest job per definition, grouped by definition.
    pub fn job_groups(&self) -> Vec<JobGroup<'_>> {
        self.jobs.as_deref().map(JobGroup::all).unwrap_or_default()
    }

    /// The registries' indexes, statistics and migrations, grouped by definition; with the
    /// entries dropped when `dropped`, else without them.
    pub fn definitions(&self, dropped: bool) -> Vec<DefinitionGroup<'_>> {
        self.registry
            .as_deref()
            .map(|rows| DefinitionGroup::all(rows, dropped))
            .unwrap_or_default()
    }

    /// The dropped entries, how many and RocksDB's estimate of what they still take.
    pub fn dropped(&self) -> (usize, u64) {
        self.registry.as_deref().map_or((0, 0), |rows| {
            rows.iter()
                .filter(|r| r.status == "dropped")
                .fold((0, 0), |(n, size), r| {
                    (n + 1, size + r.approx_size_bytes.unwrap_or_default())
                })
        })
    }

    /// Works out how far each unfinished job is and when it should end, at `now`, with the
    /// rates `rates` measured across refreshes, if any; see [`Estimate`].
    pub fn estimate(&mut self, now: DateTime<Utc>, rates: Option<&Rates>) {
        if let Ok(jobs) = &mut self.jobs {
            estimate(jobs, now, rates);
        }
    }

    /// How many replicas have a registry.
    pub fn registries(&self) -> usize {
        self.registry.as_deref().map_or(0, |rows| {
            rows.iter().filter(|r| r.kind == "registry").count()
        })
    }
}

fn decode<T: DeserializeOwned>(tables: &Tables, table: &str) -> Result<Vec<T>, String> {
    match tables.get(table) {
        None => Err("not read".to_owned()),
        Some(Err(err)) => Err(err.clone()),
        Some(Ok(rows)) => rows
            .iter()
            .map(|row| T::deserialize(row).map_err(|err| err.to_string()))
            .collect(),
    }
}

/// Where a job is, the most pressing first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum JobState {
    /// its latest attempt failed
    Failing,
    /// its replica's driver holds it back
    Blocked,
    Running,
    /// between passes
    Waiting,
    /// no slice yet
    Pending,
    Completed,
    Cancelled,
}

impl JobState {
    pub fn label(self) -> &'static str {
        match self {
            JobState::Failing => "failing",
            JobState::Blocked => "blocked",
            JobState::Running => "running",
            JobState::Waiting => "waiting",
            JobState::Pending => "pending",
            JobState::Completed => "completed",
            JobState::Cancelled => "cancelled",
        }
    }

    pub fn is_finished(self) -> bool {
        matches!(self, JobState::Completed | JobState::Cancelled)
    }
}

impl MigrationJobRow {
    pub fn state(&self) -> JobState {
        match self.status.as_str() {
            "completed" => JobState::Completed,
            "cancelled" => JobState::Cancelled,
            _ if self.consecutive_failures > 0 => JobState::Failing,
            _ if self.blocked_by.is_some() => JobState::Blocked,
            "running" => JobState::Running,
            "waiting" => JobState::Waiting,
            _ => JobState::Pending,
        }
    }

    /// How far it is, in percent: 100 once completed, else its estimate's, none without one.
    pub fn percent(&self) -> f64 {
        match self.state() {
            JobState::Completed => 100.0,
            _ => self
                .estimate
                .as_ref()
                .map_or_else(
                    || f64::from(self.progress_percent.unwrap_or(0)),
                    |e| e.percent.unwrap_or(0.0),
                )
                .min(100.0),
        }
    }

    /// Whether its progress is known: once finished, or from its estimate.
    pub fn has_progress(&self) -> bool {
        self.state().is_finished()
            || self
                .estimate
                .as_ref()
                .map_or_else(|| self.progress_percent.is_some(), |e| e.percent.is_some())
    }

    /// When it should end, while unfinished.
    pub fn eta_estimate(&self) -> Option<DateTime<Utc>> {
        if self.state().is_finished() {
            return None;
        }
        self.estimate.as_ref().map_or(self.eta, |e| e.eta)
    }

    /// Whether its progress and ETA come from its walk's position in the key space, while
    /// unfinished: no completed copy of its partition gives the rows it has ahead.
    pub fn is_approximate(&self) -> bool {
        !self.state().is_finished()
            && self
                .estimate
                .as_ref()
                .is_none_or(|e| e.basis == Basis::Keys)
    }

    pub fn node(&self) -> Option<PlainNodeId> {
        self.plain_node_id.parse().ok()
    }

    /// When it started: its first slice, else its creation.
    pub fn start(&self) -> Option<DateTime<Utc>> {
        self.started_at.or(self.created_at)
    }

    /// How long it took, once finished, or has been running until `now`.
    pub fn elapsed(&self, now: DateTime<Utc>) -> Option<TimeDelta> {
        let end = if self.state().is_finished() {
            self.finished_at?
        } else {
            now
        };
        Some(end - self.start()?)
    }
}

impl RegistryRow {
    /// How long it took to complete since it was registered, once complete.
    pub fn build_time(&self) -> Option<TimeDelta> {
        (self.status == "complete").then_some(self.completed_at? - self.registered_at?)
    }

    /// How long it has been building or in progress until `now`.
    pub fn building_for(&self, now: DateTime<Utc>) -> Option<TimeDelta> {
        matches!(self.status.as_str(), "backfilling" | "in_progress")
            .then_some(now - self.registered_at?)
    }
}

/// The median and the largest of some durations, with what took the largest.
pub struct Spread<T> {
    pub median: TimeDelta,
    pub max: TimeDelta,
    pub slowest: T,
}

impl<T: Copy> Spread<T> {
    fn of(durations: impl Iterator<Item = (T, TimeDelta)>) -> Option<Self> {
        let mut durations: Vec<_> = durations.collect();
        durations.sort_by_key(|(_, d)| *d);
        let (slowest, max) = *durations.last()?;
        Some(Spread {
            median: durations[durations.len() / 2].1,
            max,
            slowest,
        })
    }
}

/// The jobs running one definition: each replica's latest, as a replica keeps the jobs of an
/// index it dropped and registered again until they expire.
pub struct JobGroup<'a> {
    pub name: &'a str,
    pub kind: &'a str,
    /// by partition, then node
    pub jobs: Vec<&'a MigrationJobRow>,
}

impl<'a> JobGroup<'a> {
    /// By definition, ordered by name.
    pub fn all(rows: &'a [MigrationJobRow]) -> Vec<Self> {
        let mut latest: BTreeMap<(&str, u32, &str), &MigrationJobRow> = BTreeMap::new();
        for row in rows {
            let key = (
                row.name.as_str(),
                row.partition_id,
                row.plain_node_id.as_str(),
            );
            match latest.get(&key) {
                Some(seen) if (seen.created_at, seen.job_id) >= (row.created_at, row.job_id) => {}
                _ => {
                    latest.insert(key, row);
                }
            }
        }
        latest
            .into_values()
            .chunk_by(|row| row.name.as_str())
            .into_iter()
            .map(|(name, jobs)| {
                let jobs: Vec<_> = jobs
                    .sorted_by_key(|j| (j.partition_id, j.node(), j.job_id))
                    .collect();
                JobGroup {
                    name,
                    kind: jobs[0].kind.as_str(),
                    jobs,
                }
            })
            .collect()
    }

    /// All the groups' jobs as one.
    pub fn merged(groups: &[JobGroup<'a>]) -> Self {
        JobGroup {
            name: "all",
            kind: "",
            jobs: groups.iter().flat_map(|g| g.jobs.iter().copied()).collect(),
        }
    }

    pub fn count(&self, state: JobState) -> usize {
        self.jobs.iter().filter(|j| j.state() == state).count()
    }

    /// The partition replicas its jobs run on.
    pub fn replicas(&self) -> usize {
        self.jobs
            .iter()
            .map(|j| (j.partition_id, j.plain_node_id.as_str()))
            .unique()
            .count()
    }

    /// The jobs that count towards progress: all but the cancelled ones.
    fn counted(&self) -> impl Iterator<Item = &&'a MigrationJobRow> {
        self.jobs
            .iter()
            .filter(|j| j.state() != JobState::Cancelled)
    }

    /// The share of the jobs that completed, and the share of the work the others did, so that
    /// they add up to the progress.
    pub fn shares(&self) -> (f64, f64) {
        let total = self.counted().count();
        if total == 0 {
            return (0.0, 0.0);
        }
        let completed = self.count(JobState::Completed) as f64;
        let partial: f64 = self
            .counted()
            .filter(|j| j.state() != JobState::Completed)
            .map(|j| j.percent() / 100.0)
            .sum();
        (completed / total as f64, partial / total as f64)
    }

    /// The progress of all its jobs, in percent; NULL progress counts as none.
    pub fn percent(&self) -> f64 {
        let (completed, partial) = self.shares();
        (completed + partial) * 100.0
    }

    /// The most pressing state of its jobs.
    pub fn state(&self) -> JobState {
        let states = self.jobs.iter().map(|j| j.state());
        let unfinished = states.clone().filter(|s| !s.is_finished()).min();
        unfinished.unwrap_or_else(|| states.min().unwrap_or(JobState::Completed))
    }

    /// The unfinished job expected to end last, and when.
    pub fn last_eta(&self) -> Option<(&'a MigrationJobRow, DateTime<Utc>)> {
        self.jobs
            .iter()
            .filter_map(|j| Some((*j, j.eta_estimate()?)))
            .max_by_key(|(_, eta)| *eta)
    }

    /// Whether its progress and last ETA are approximate: some unfinished job's are, or have no
    /// basis at all.
    pub fn is_approximate(&self) -> bool {
        self.counted().any(|j| j.is_approximate())
    }

    pub fn started_at(&self) -> Option<DateTime<Utc>> {
        self.jobs.iter().filter_map(|j| j.start()).min()
    }

    /// From its first job's start to its last one's end, or to `now` while some still run.
    pub fn elapsed(&self, now: DateTime<Utc>) -> Option<TimeDelta> {
        let end = if self.jobs.iter().all(|j| j.state().is_finished()) {
            self.finished_at()?
        } else {
            now
        };
        Some(end - self.started_at()?)
    }

    /// How long its finished jobs took each.
    pub fn job_times(&self, now: DateTime<Utc>) -> Option<Spread<&'a MigrationJobRow>> {
        Spread::of(
            self.jobs
                .iter()
                .filter(|j| j.state() == JobState::Completed)
                .filter_map(|j| Some((*j, j.elapsed(now)?))),
        )
    }

    /// When the last job finished, once all did.
    pub fn finished_at(&self) -> Option<DateTime<Utc>> {
        if !self.jobs.iter().all(|j| j.state().is_finished()) {
            return None;
        }
        self.jobs.iter().filter_map(|j| j.finished_at).max()
    }

    /// The rows its jobs changed in one copy of the data: what each replica's jobs changed
    /// together, in each partition its replica furthest along's. Summing the replicas would count
    /// each row once per copy.
    pub fn rows_changed(&self) -> u64 {
        per_copy(self.jobs.iter().copied(), |j| j.rows_changed)
    }

    /// The source rows the replicas' walks examined, in one copy of the data like
    /// [`Self::rows_changed`], each walk once: its jobs each report all of its rows.
    pub fn rows_walked(&self) -> u64 {
        per_copy(self.walks(), |j| j.rows_examined)
    }

    /// The failed attempts of its replicas' walks, each walk's once: a walk's failure counts on
    /// each of its jobs. Replicas fail apart, so this adds them all up.
    pub fn failures(&self) -> u32 {
        self.walks().map(|j| j.failures).sum()
    }

    /// One job per walk on each replica, the one furthest along. The table names the walk a job
    /// runs in, or ran in last once it waits or finishes. A job that hasn't walked yet, or one
    /// from a server that names no walks, counts in the walk of the jobs created with it if one
    /// is named; otherwise a migration walks alone, and index backfills created together share
    /// one walk.
    fn walks(&self) -> impl Iterator<Item = &'a MigrationJobRow> {
        let named: HashMap<_, u64> = self
            .jobs
            .iter()
            .copied()
            .filter(|j| j.kind != "migration")
            .filter_map(|j| {
                let replica = (j.partition_id, j.plain_node_id.as_str(), j.created_at);
                Some((replica, j.walk?))
            })
            .collect();
        self.jobs
            .iter()
            .copied()
            .into_group_map_by(move |j| {
                let walk = match j.walk {
                    Some(walk) => Walk::Named(walk),
                    None if j.kind == "migration" => Walk::Migration(j.name.as_str()),
                    None => named
                        .get(&(j.partition_id, j.plain_node_id.as_str(), j.created_at))
                        .map_or(Walk::CreatedAt(j.created_at), |walk| Walk::Named(*walk)),
                };
                (j.partition_id, j.plain_node_id.as_str(), walk)
            })
            .into_values()
            .filter_map(|jobs| {
                jobs.into_iter()
                    .max_by_key(|j| (j.rows_examined, j.failures))
            })
    }

    /// Why its jobs are held back, with how many each.
    pub fn blocked(&self) -> Vec<(&'a str, usize)> {
        self.jobs
            .iter()
            .filter(|j| !j.state().is_finished())
            .filter_map(|j| j.blocked_by.as_deref())
            .counts()
            .into_iter()
            .sorted()
            .collect()
    }

    /// The latest failure, with the job it hit.
    pub fn last_error(&self) -> Option<&'a MigrationJobRow> {
        self.jobs
            .iter()
            .filter(|j| j.last_error.is_some())
            .max_by_key(|j| j.last_error_at)
            .copied()
    }
}

/// Which walk a job is part of, on its replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Walk<'a> {
    /// as the table names it
    Named(u64),
    /// a migration's own
    Migration(&'a str),
    /// the walk of the index backfills created together
    CreatedAt(Option<DateTime<Utc>>),
}

/// The sum of `rows` over one copy of the data: in each partition, the replica whose `jobs` add
/// up to the most.
fn per_copy<'a>(
    jobs: impl Iterator<Item = &'a MigrationJobRow>,
    rows: impl Fn(&MigrationJobRow) -> u64,
) -> u64 {
    jobs.into_group_map_by(|j| j.partition_id)
        .into_values()
        .map(|jobs| {
            jobs.into_iter()
                .into_group_map_by(|j| j.plain_node_id.as_str())
                .into_values()
                .map(|jobs| jobs.into_iter().map(&rows).sum::<u64>())
                .max()
                .unwrap_or_default()
        })
        .sum()
}

/// One definition across the replicas' registries.
pub struct DefinitionGroup<'a> {
    pub definition: &'a str,
    pub kind: &'a str,
    /// by partition, then node; a replica can list it twice, dropped and registered again
    pub entries: Vec<&'a RegistryRow>,
}

impl<'a> DefinitionGroup<'a> {
    /// By definition, ordered by name, without the registries' own rows, and without the
    /// dropped entries unless `dropped`.
    pub fn all(rows: &'a [RegistryRow], dropped: bool) -> Vec<Self> {
        let node = |r: &RegistryRow| r.plain_node_id.parse::<PlainNodeId>().ok();
        rows.iter()
            .filter(|r| r.kind != "registry")
            .filter(|r| dropped || r.status != "dropped")
            .sorted_by_key(|r| (r.definition.as_str(), r.partition_id, node(r), r.id))
            .chunk_by(|r| r.definition.as_str())
            .into_iter()
            .map(|(definition, entries)| {
                let entries: Vec<_> = entries.collect();
                DefinitionGroup {
                    definition,
                    // a dropped entry may be of a kind this binary doesn't know; the live one wins
                    kind: entries
                        .iter()
                        .find(|e| e.status != "dropped")
                        .unwrap_or(&entries[0])
                        .kind
                        .as_str(),
                    entries,
                }
            })
            .collect()
    }

    pub fn count(&self, status: &str) -> usize {
        self.entries.iter().filter(|e| e.status == status).count()
    }

    /// The entries that aren't dropped.
    pub fn live(&self) -> impl Iterator<Item = &&'a RegistryRow> {
        self.entries.iter().filter(|e| e.status != "dropped")
    }

    /// The storage RocksDB estimates one copy of the live entries takes: in each partition, the
    /// average of its replicas'. Summing the replicas would count it once per copy.
    pub fn size_per_copy(&self) -> u64 {
        self.live()
            .filter_map(|e| Some((e.partition_id, e.approx_size_bytes?)))
            .into_group_map()
            .values()
            .map(|sizes| sizes.iter().sum::<u64>() / sizes.len() as u64)
            .sum()
    }

    /// The storage RocksDB estimates the entries of `status` take on all their replicas together,
    /// all but the dropped ones' when `None`.
    pub fn size_on_disk(&self, status: Option<&str>) -> u64 {
        self.entries
            .iter()
            .filter(|e| match status {
                Some(status) => e.status == status,
                None => e.status != "dropped",
            })
            .filter_map(|e| e.approx_size_bytes)
            .sum()
    }

    /// Whether every replica that lists it live has it complete; also when only dropped entries
    /// are left, as nothing is being built.
    pub fn is_complete(&self) -> bool {
        self.live().all(|e| e.status == "complete")
    }

    /// The versions that registered the live entries.
    pub fn versions(&self) -> Vec<&'a str> {
        self.live()
            .filter_map(|e| e.registered_by_version.as_deref())
            .unique()
            .sorted()
            .collect()
    }

    /// How long the complete entries took to build, each on its replica.
    pub fn build_times(&self) -> Option<Spread<&'a RegistryRow>> {
        Spread::of(
            self.entries
                .iter()
                .filter_map(|e| Some((*e, e.build_time()?))),
        )
    }

    /// How long the entry building the longest has been at it until `now`.
    pub fn building_for(&self, now: DateTime<Utc>) -> Option<TimeDelta> {
        self.entries
            .iter()
            .filter_map(|e| e.building_for(now))
            .max()
    }

    /// Why entries were dropped, with how many each.
    pub fn drop_reasons(&self) -> Vec<(&'a str, usize)> {
        self.entries
            .iter()
            .filter_map(|e| e.drop_reason.as_deref())
            .counts()
            .into_iter()
            .sorted()
            .collect()
    }
}

/// What an unfinished job's progress and ETA are worked out from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Basis {
    /// The rows its pass walked out of the rows a completed copy of its partition walked, and the
    /// rows left at the rate it walks them.
    Rows,
    /// Its walk's position in the replica's key range, as the server reports it. Rows crowd the
    /// keys of a few objects, so on some partitions this is hours off.
    Keys,
}

/// How far an unfinished job is and when it should end.
///
/// Both copies of a partition walk about the same rows, so once one copy completed a job, the
/// rows it walked are the other copies' total too: their progress is the rows their pass walked
/// out of that, capped below 100% until they complete, and their ETA the rows left at the rate
/// they walk them. Without a completed copy, past its first pass, or before its pass walked a
/// row, a job falls back to what the server reports from its walk's position in the key space.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Estimate {
    pub basis: Basis,
    /// in percent; none before the walk moved
    pub percent: Option<f64>,
    pub eta: Option<DateTime<Utc>>,
    /// the rows its pass should walk: the most a completed copy of its partition walked
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_rows: Option<u64>,
    /// the rows its walk examines per second: over the last minutes of refreshes when there were
    /// some, else since its pass started
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows_per_second: Option<f64>,
}

/// The highest progress a job's rows can show before it completes: only its status says it did.
const MAX_UNFINISHED_PERCENT: f64 = 99.0;

/// Works out each unfinished job's [`Estimate`] at `now`.
fn estimate(jobs: &mut [MigrationJobRow], now: DateTime<Utc>, rates: Option<&Rates>) {
    // Each replica's latest job only: a replica keeps the jobs of an index it dropped and
    // registered again, which walked the data of another time.
    let totals: HashMap<(String, u32), u64> = JobGroup::all(jobs)
        .iter()
        .flat_map(|group| group.jobs.iter())
        .filter(|j| j.state() == JobState::Completed && j.passes == 1 && j.walked_one_pass())
        .filter(|j| j.rows_examined > 0)
        .fold(HashMap::new(), |mut totals, j| {
            let total = totals.entry((j.name.clone(), j.partition_id)).or_default();
            *total = (*total).max(j.rows_examined);
            totals
        });
    for job in jobs.iter_mut() {
        if job.state().is_finished() {
            job.estimate = None;
            continue;
        }
        let first_pass = job.passes == 0 && job.walked_one_pass();
        let measured = rates.and_then(|rates| rates.rate(job));
        let average = first_pass.then(|| average_rate(job, now)).flatten();
        let rows_per_second = measured.or(average);
        // a walk held back over the whole window takes the pace of its pass so far
        let pace = measured
            .filter(|rate| *rate > 0.0)
            .or(average)
            .filter(|rate| *rate > 0.0);
        let total_rows = first_pass
            .then(|| totals.get(&(job.name.clone(), job.partition_id)).copied())
            .flatten();
        job.estimate = Some(match total_rows.zip(pace) {
            Some((total, pace)) => {
                let rows = job.rows_examined;
                let left = total.saturating_sub(rows);
                Estimate {
                    basis: Basis::Rows,
                    percent: Some((rows as f64 * 100.0 / total as f64).min(MAX_UNFINISHED_PERCENT)),
                    eta: eta_after(now, left as f64 / pace),
                    total_rows,
                    rows_per_second,
                }
            }
            None => Estimate {
                basis: Basis::Keys,
                percent: job.progress_percent.map(f64::from),
                eta: job.eta,
                total_rows: None,
                rows_per_second,
            },
        });
    }
}

impl MigrationJobRow {
    /// Whether the rows it examined are its current or last full pass's alone: that pass began
    /// with its first slice. Rows examined add up every slice the job ran, and a job that joined a
    /// walk under way first walks the rest of it without starting a pass, so neither the rows of
    /// that suffix nor those of earlier passes belong to its pass.
    fn walked_one_pass(&self) -> bool {
        matches!(
            (self.pass_started_at, self.started_at),
            (Some(pass), Some(first)) if pass <= first
        )
    }
}

/// The rows per second `job`'s first pass walked since it started, until `now`.
fn average_rate(job: &MigrationJobRow, now: DateTime<Utc>) -> Option<f64> {
    let elapsed = (now - job.pass_started_at?).num_milliseconds();
    (elapsed > 0).then(|| job.rows_examined as f64 * 1000.0 / elapsed as f64)
}

/// `now` plus `seconds`, unless that's past what a timestamp holds.
fn eta_after(now: DateTime<Utc>, seconds: f64) -> Option<DateTime<Utc>> {
    let millis = (seconds * 1000.0).ceil();
    if !millis.is_finite() || millis > i64::MAX as f64 {
        return None;
    }
    now.checked_add_signed(TimeDelta::try_milliseconds(millis as i64)?)
}

/// The rows each unfinished job has examined at each refresh of a watch, for a rate that follows
/// changes of pace within minutes. A replica's walk runs at a third of the pace on the leader
/// than on a follower, so the average since its pass started lags for hours after leadership
/// moves.
#[derive(Debug, Default)]
pub struct Rates {
    /// by partition, node and job: when, and how many rows its job had examined
    samples: HashMap<JobKey, VecDeque<(DateTime<Utc>, u64)>>,
}

/// A job on its replica: partition, node and ID.
type JobKey = (u32, String, u32);

impl Rates {
    /// How far back the rate looks.
    const WINDOW: TimeDelta = TimeDelta::minutes(5);
    /// The shortest span of samples that gives a rate.
    const MIN_SPAN: TimeDelta = TimeDelta::seconds(30);

    /// Records the rows `view`'s unfinished jobs examined at `at`, keeping a job's samples over
    /// [`Self::WINDOW`] and one before it, and forgetting the jobs no longer listed or finished.
    pub fn record(&mut self, view: &MigrationsView, at: DateTime<Utc>) {
        let Ok(jobs) = &view.jobs else {
            return;
        };
        let mut samples = std::mem::take(&mut self.samples);
        for job in jobs.iter().filter(|j| !j.state().is_finished()) {
            let key = (job.partition_id, job.plain_node_id.clone(), job.job_id);
            let mut series = samples.remove(&key).unwrap_or_default();
            match series.back() {
                // started over: what it walked before no longer counts
                Some((_, rows)) if *rows > job.rows_examined => series.clear(),
                Some((seen, _)) if *seen >= at => {
                    self.samples.insert(key, series);
                    continue;
                }
                _ => {}
            }
            series.push_back((at, job.rows_examined));
            while series.len() > 2 && series[1].0 <= at - Self::WINDOW {
                series.pop_front();
            }
            self.samples.insert(key, series);
        }
    }

    /// The rows per second `job` examined over its samples, once they span
    /// [`Self::MIN_SPAN`].
    fn rate(&self, job: &MigrationJobRow) -> Option<f64> {
        let key = (job.partition_id, job.plain_node_id.clone(), job.job_id);
        let series = self.samples.get(&key)?;
        let ((from, from_rows), (to, to_rows)) = (series.front()?, series.back()?);
        let span = *to - *from;
        (span >= Self::MIN_SPAN).then(|| {
            to_rows.saturating_sub(*from_rows) as f64 * 1000.0 / span.num_milliseconds() as f64
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn job(
        node: &str,
        partition: u32,
        id: u32,
        status: &str,
        progress: Option<u32>,
    ) -> MigrationJobRow {
        MigrationJobRow {
            plain_node_id: node.to_owned(),
            partition_id: partition,
            job_id: id,
            kind: "index_backfill".to_owned(),
            name: "service_stats/1".to_owned(),
            status: status.to_owned(),
            progress_percent: progress,
            created_at: DateTime::from_timestamp(i64::from(id), 0),
            ..Default::default()
        }
    }

    /// `job` with a pass that began with its first slice at `at`, which committed a second later.
    fn from_the_start(mut job: MigrationJobRow, at: DateTime<Utc>) -> MigrationJobRow {
        job.pass_started_at = Some(at);
        job.started_at = Some(at + TimeDelta::seconds(1));
        job
    }

    /// Rows decode from the JSON the query returns, timestamps with their zone; each replica
    /// counts its latest job only, and the group's progress adds the completed jobs and the
    /// others' share of the work.
    #[test]
    fn jobs_group_by_definition_with_each_replicas_latest() {
        let row: MigrationJobRow = serde_json::from_value(json!({
            "plain_node_id": "N2",
            "partition_id": 3,
            "job_id": 97,
            "kind": "index_backfill",
            "name": "service_stats/1",
            "status": "running",
            "progress_percent": 5,
            "eta": "2026-12-02T15:24:20.679+00:00",
            "started_at": "2026-12-02T15:03:09.696",
            "consecutive_failures": 0,
        }))
        .unwrap();
        assert_eq!(
            row.eta.unwrap().to_rfc3339(),
            "2026-12-02T15:24:20.679+00:00"
        );
        assert!(row.started_at.is_some() && row.finished_at.is_none());
        assert_eq!(row.node(), Some(PlainNodeId::new(2)));

        let mut failing = job("N2", 1, 11, "running", Some(10));
        failing.consecutive_failures = 2;
        let mut rows = vec![
            // the job of the index before it was dropped, superseded by job 10
            job("N1", 0, 3, "completed", None),
            job("N1", 0, 10, "running", Some(50)),
            job("N2", 0, 10, "completed", None),
            failing,
        ];
        for (row, changed) in rows.iter_mut().zip([1_000, 50, 80, 10]) {
            row.rows_changed = changed;
        }
        let groups = JobGroup::all(&rows);
        assert_eq!(groups.len(), 1);
        let group = &groups[0];
        assert_eq!(group.jobs.len(), 3);
        assert_eq!(group.count(JobState::Completed), 1);
        assert_eq!(group.state(), JobState::Failing);
        // one of three done, and 50% + 10% of the other two
        let (completed, partial) = group.shares();
        assert!((completed - 1.0 / 3.0).abs() < 1e-9 && (partial - 0.2).abs() < 1e-9);
        assert!((group.percent() - 53.333).abs() < 0.01);
        // one copy: partition 0's furthest replica, and partition 1's; not the superseded job
        assert_eq!(group.rows_changed(), 80 + 10);
        assert_eq!(group.finished_at(), None);
        // running since its first job was created, until now
        let now = DateTime::from_timestamp(100, 0).unwrap();
        assert_eq!(group.elapsed(now), Some(TimeDelta::seconds(90)));
        assert!(group.job_times(now).is_none());
    }

    /// Definitions that share a walk each report its rows and failures; all of them together
    /// count each walk once, add up a replica's walks, and take one copy of the data.
    #[test]
    fn shared_walks_count_once() {
        let created = DateTime::from_timestamp(5, 0);
        let mut rows = Vec::new();
        for (node, examined, failures) in [("N1", 100, 2), ("N2", 90, 1)] {
            // created together on the replica: one walk
            for (id, name) in [(10, "service_stats/1"), (11, "entry_by_created/1")] {
                let mut job = job(node, 0, id, "running", Some(50));
                job.name = name.to_owned();
                job.created_at = created;
                job.rows_examined = examined;
                job.rows_changed = examined - 10;
                job.failures = failures;
                rows.push(job);
            }
        }
        // a migration walking alone on N2, created at the same moment
        let mut migration = job("N2", 0, 12, "running", Some(20));
        migration.kind = "migration".to_owned();
        migration.name = "jc_orphan_cleanup/1".to_owned();
        migration.created_at = created;
        migration.rows_examined = 40;
        migration.rows_changed = 4;
        migration.failures = 3;
        rows.push(migration);

        let groups = JobGroup::all(&rows);
        let service = groups.iter().find(|g| g.name == "service_stats/1").unwrap();
        // one definition: its furthest replica's rows, both replicas' failures
        assert_eq!(
            (
                service.rows_walked(),
                service.rows_changed(),
                service.failures()
            ),
            (100, 90, 3)
        );
        let all = JobGroup::merged(&groups);
        assert_eq!((all.jobs.len(), all.replicas()), (5, 2));
        // N1 walked 100 rows; N2 90 and 40 in two walks, the copy furthest along
        assert_eq!(all.rows_walked(), 130);
        // N1's two indexes changed 90 each; N2's 80 each and its migration 4
        assert_eq!(all.rows_changed(), 180);
        // N1's walk failed twice, N2's once, and N2's migration three times
        assert_eq!(all.failures(), 6);
    }

    /// The walk the table names counts a late joiner once, and a finished job created with a
    /// running walk's jobs counts in that walk.
    #[test]
    fn named_walks_count_late_joiners_once() {
        let mut first = job("N1", 0, 10, "running", Some(60));
        first.walk = Some(5);
        first.rows_examined = 100;
        first.failures = 1;
        // joined walk 5 after it started: fewer rows, the same walk
        let mut late = job("N1", 0, 11, "running", Some(60));
        late.name = "entry_by_created/1".to_owned();
        late.walk = Some(5);
        late.rows_examined = 30;
        late.failures = 1;
        // created with the first, cancelled since: the table names no walk for it any more
        let mut cancelled = job("N1", 0, 10, "cancelled", None);
        cancelled.name = "scope_stats/2".to_owned();
        cancelled.rows_examined = 40;
        cancelled.failures = 1;
        let rows = vec![first, late, cancelled];
        let all = JobGroup::merged(&JobGroup::all(&rows));
        assert_eq!((all.rows_walked(), all.failures()), (100, 1));
    }

    /// A copy whose rows crowd a few keys: the server's 27% and ETA come from the key space. The
    /// other copy of its partition completed after 73.9M rows, so 29M walked in two hours is 39%,
    /// with 44.9M rows left at 4,028 rows/s. A partition without a completed copy keeps the
    /// server's numbers, marked approximate, and so does a job past its first pass.
    #[test]
    fn a_completed_copy_gives_the_rows_ahead() {
        let now = DateTime::from_timestamp(1_000_000, 0).unwrap();
        let hours = TimeDelta::hours;
        let mut done = from_the_start(job("N1", 31, 10, "completed", None), now - hours(5));
        done.passes = 1;
        done.rows_examined = 73_900_160;
        let mut running = from_the_start(job("N2", 31, 10, "running", Some(27)), now - hours(2));
        running.rows_examined = 29_000_000;
        running.eta = Some(now + hours(9));
        let mut alone = from_the_start(job("N1", 32, 10, "running", Some(27)), now - hours(1));
        alone.rows_examined = 5_000;
        alone.eta = Some(now + hours(3));
        // past its first pass: its rows count both passes
        let mut second_pass = job("N2", 31, 11, "running", Some(10));
        second_pass.name = "entry_by_created/1".to_owned();
        second_pass.passes = 1;
        second_pass.rows_examined = 80_000_000;
        let mut done_twice = job("N1", 31, 11, "completed", None);
        done_twice.name = "entry_by_created/1".to_owned();
        done_twice.passes = 2;
        done_twice.rows_examined = 150_000_000;
        let mut view = MigrationsView {
            jobs: Ok(vec![done, running, alone, second_pass, done_twice]),
            registry: Ok(Vec::new()),
        };
        view.estimate(now, None);
        let jobs = view.jobs.as_ref().unwrap();

        assert_eq!(jobs[0].estimate, None);
        let estimate = jobs[1].estimate.as_ref().unwrap();
        assert_eq!(estimate.basis, Basis::Rows);
        assert_eq!(estimate.total_rows, Some(73_900_160));
        assert!((estimate.percent.unwrap() - 39.24).abs() < 0.01);
        let rate = estimate.rows_per_second.unwrap();
        assert!((rate - 29_000_000.0 / 7_200.0).abs() < 1e-6);
        let left = (estimate.eta.unwrap() - now).num_milliseconds() as f64 / 1000.0;
        assert!((left - 44_900_160.0 / rate).abs() < 0.001);
        assert!(!jobs[1].is_approximate());

        for keys in [&jobs[2], &jobs[3]] {
            let estimate = keys.estimate.as_ref().unwrap();
            assert_eq!(estimate.basis, Basis::Keys);
            assert_eq!(estimate.total_rows, None);
            assert!(keys.is_approximate());
        }
        assert_eq!(jobs[2].percent(), 27.0);
        assert_eq!(jobs[2].eta_estimate(), Some(now + hours(3)));
        assert!(jobs[2].estimate.as_ref().unwrap().rows_per_second.is_some());
        // a later pass's rows don't make a rate since that pass started
        assert_eq!(jobs[3].estimate.as_ref().unwrap().rows_per_second, None);

        let groups = JobGroup::all(jobs);
        let service = groups.iter().find(|g| g.name == "service_stats/1").unwrap();
        assert!(service.is_approximate());
        // partition 31 ends last at its rows' ETA, in about three hours, not the server's nine
        let (last, at) = service.last_eta().unwrap();
        assert_eq!((last.partition_id, at), (31, estimate.eta.unwrap()));

        // walked past the other copy's rows: done only once its status says so
        let mut view = MigrationsView {
            jobs: Ok(vec![view.jobs.as_ref().unwrap()[0].clone(), {
                let mut ahead = jobs[1].clone();
                ahead.rows_examined = 74_000_000;
                ahead
            }]),
            registry: Ok(Vec::new()),
        };
        view.estimate(now, None);
        let ahead = &view.jobs.as_ref().unwrap()[1];
        assert_eq!(ahead.percent(), MAX_UNFINISHED_PERCENT);
        assert_eq!(ahead.eta_estimate(), Some(now));
        assert!(!JobGroup::all(view.jobs.as_ref().unwrap())[0].is_approximate());
    }

    /// Rows that aren't one pass's alone give no total and no progress: a copy that joined its
    /// walk late walked the rest of that walk before its own pass, and a replica's completion of
    /// an index it dropped since walked the data of another time.
    #[test]
    fn only_whole_passes_compare_rows() {
        let now = DateTime::from_timestamp(1_000_000, 0).unwrap();
        let hours = TimeDelta::hours;
        let estimated = |jobs: Vec<MigrationJobRow>| {
            let mut view = MigrationsView {
                jobs: Ok(jobs),
                registry: Ok(Vec::new()),
            };
            view.estimate(now, None);
            view.jobs.unwrap()
        };
        let mut done = from_the_start(job("N1", 0, 10, "completed", None), now - hours(5));
        done.passes = 1;
        done.rows_examined = 1_000_000;
        // joined late: a suffix from its first slice, then its own pass, rows of both
        let mut late = job("N2", 0, 10, "running", Some(40));
        late.started_at = Some(now - hours(3));
        late.pass_started_at = Some(now - hours(2));
        late.rows_examined = 700_000;
        // still in the suffix: no pass started
        let mut suffix = job("N2", 0, 10, "running", Some(40));
        suffix.started_at = Some(now - hours(1));
        suffix.rows_examined = 200_000;
        for jobs in [
            estimated(vec![done.clone(), late]),
            estimated(vec![done.clone(), suffix]),
        ] {
            assert_eq!(jobs[1].estimate.as_ref().unwrap().basis, Basis::Keys);
            assert!(jobs[1].is_approximate());
        }

        // completed after a suffix: its rows aren't a total for the other copy
        let mut on_time = from_the_start(job("N2", 0, 10, "running", Some(40)), now - hours(2));
        on_time.rows_examined = 700_000;
        let mut done_late = done.clone();
        done_late.started_at = Some(now - hours(6));
        let jobs = estimated(vec![done_late, on_time.clone()]);
        assert_eq!(jobs[1].estimate.as_ref().unwrap().basis, Basis::Keys);

        // N1 dropped and registered the index again: its earlier job completed, its latest runs
        let mut dropped = done.clone();
        dropped.job_id = 3;
        dropped.created_at = DateTime::from_timestamp(3, 0);
        let mut again = on_time.clone();
        again.plain_node_id = "N1".to_owned();
        let jobs = estimated(vec![dropped, again, on_time.clone()]);
        assert!(jobs[1..].iter().all(|j| j.is_approximate()));

        // the other copy's completion of the same registration is a total
        let jobs = estimated(vec![done, on_time]);
        assert_eq!(
            jobs[1].estimate.as_ref().unwrap().total_rows,
            Some(1_000_000)
        );
    }

    /// Across refreshes the rate follows the last five minutes: a walk that tripled its pace
    /// when its replica lost leadership shows the new pace, not the average since its pass
    /// started. A walk that started over drops what it walked before.
    #[test]
    fn rates_follow_the_last_minutes() {
        let start = DateTime::from_timestamp(1_000_000, 0).unwrap();
        let minutes = TimeDelta::minutes;
        let mut done = from_the_start(job("N1", 0, 10, "completed", None), start - minutes(90));
        done.passes = 1;
        done.rows_examined = 10_000_000;
        let running = from_the_start(job("N2", 0, 10, "running", Some(5)), start);
        let mut rates = Rates::default();
        let mut view = MigrationsView {
            jobs: Ok(vec![done, running]),
            registry: Ok(Vec::new()),
        };
        let mut at = start;
        let mut rows = 0;
        // an hour at 1,000 rows/s, then ten minutes at 3,000
        for minute in 0..70 {
            rows += if minute < 60 { 60_000 } else { 180_000 };
            at = start + minutes(minute + 1);
            view.jobs.as_mut().unwrap()[1].rows_examined = rows;
            rates.record(&view, at);
        }
        view.estimate(at, Some(&rates));
        let estimate = view.jobs.as_ref().unwrap()[1].estimate.clone().unwrap();
        assert!((estimate.rows_per_second.unwrap() - 3_000.0).abs() < 1e-6);
        // without the refreshes: the average since the pass started
        view.estimate(at, None);
        let average = view.jobs.as_ref().unwrap()[1].estimate.clone().unwrap();
        assert!((average.rows_per_second.unwrap() - 5_400_000.0 / 4_200.0).abs() < 1e-6);
        assert!(estimate.eta.unwrap() < average.eta.unwrap());

        // held back for longer than the window: no pace over it, so the ETA takes the average
        let held = at + minutes(6);
        for minute in 1..=6 {
            rates.record(&view, at + minutes(minute));
        }
        view.estimate(held, Some(&rates));
        let stalled = view.jobs.as_ref().unwrap()[1].estimate.clone().unwrap();
        assert_eq!(
            (stalled.basis, stalled.rows_per_second),
            (Basis::Rows, Some(0.0))
        );
        let pace = rows as f64 / (held - start).num_seconds() as f64;
        let eta = eta_after(held, (10_000_000 - rows) as f64 / pace).unwrap();
        assert!((stalled.eta.unwrap() - eta).num_milliseconds().abs() <= 1);
        let at = held;

        // started over: one sample since isn't a rate yet, so the average stands in
        view.jobs.as_mut().unwrap()[1].rows_examined = 1_000;
        rates.record(&view, at + minutes(1));
        view.estimate(at + minutes(1), Some(&rates));
        let restarted = view.jobs.as_ref().unwrap()[1].estimate.clone().unwrap();
        let elapsed = (at + minutes(1) - start).num_seconds() as f64;
        assert!((restarted.rows_per_second.unwrap() - 1_000.0 / elapsed).abs() < 1e-9);

        // a pass that walked no row yet has no pace: the server's key-based numbers stand
        view.jobs.as_mut().unwrap()[1].rows_examined = 0;
        view.estimate(at + minutes(1), None);
        let fresh = view.jobs.as_ref().unwrap()[1].estimate.clone().unwrap();
        assert_eq!(fresh.basis, Basis::Keys);
        assert!(view.jobs.as_ref().unwrap()[1].is_approximate());

        // a finished job's samples are forgotten
        view.jobs.as_mut().unwrap()[1].status = "completed".to_owned();
        rates.record(&view, at + minutes(2));
        assert!(rates.samples.is_empty());
    }

    /// Definitions leave out the registries' own rows, take the kind of their live entries, and
    /// count dropped entries apart.
    #[test]
    fn definitions_count_their_entries_by_status() {
        let at = |secs| DateTime::from_timestamp(secs, 0);
        let entry = |node: &str, id: u32, kind: &str, status: &str, size: u64| RegistryRow {
            registered_at: at(100),
            completed_at: (status == "complete").then(|| at(160 + i64::from(id)).unwrap()),
            plain_node_id: node.to_owned(),
            partition_id: 0,
            definition: if kind == "registry" {
                "registry"
            } else {
                "entry_by_created/1"
            }
            .to_owned(),
            kind: kind.to_owned(),
            id,
            status: status.to_owned(),
            approx_size_bytes: Some(size),
            drop_reason: (status == "dropped").then(|| "not-enabled".to_owned()),
            ..Default::default()
        };
        let rows = vec![
            entry("N1", 0, "registry", "present", 0),
            entry("N1", 64, "unknown(9)", "dropped", 100),
            entry("N1", 70, "secondary", "backfilling", 10),
            entry("N2", 70, "secondary", "complete", 20),
        ];
        let view = MigrationsView {
            jobs: Ok(Vec::new()),
            registry: Ok(rows),
        };
        assert_eq!(view.registries(), 1);
        assert_eq!(view.definitions(false)[0].entries.len(), 2);
        assert_eq!(view.dropped(), (1, 100));
        let groups = view.definitions(true);
        assert_eq!(groups.len(), 1);
        let group = &groups[0];
        assert_eq!(group.kind, "secondary");
        assert_eq!((group.count("complete"), group.count("dropped")), (1, 1));
        // one copy is the replicas' average, on disk is all of them
        assert_eq!(group.size_per_copy(), 15);
        assert_eq!(
            (
                group.size_on_disk(None),
                group.size_on_disk(Some("dropped"))
            ),
            (30, 100)
        );
        assert!(!group.is_complete());
        assert_eq!(group.drop_reasons(), [("not-enabled", 1)]);
        // the complete entry took 130s, the backfilling one builds for as long as it exists
        let times = group.build_times().unwrap();
        assert_eq!(
            (times.median, times.max),
            (TimeDelta::seconds(130), TimeDelta::seconds(130))
        );
        assert_eq!(times.slowest.plain_node_id, "N2");
        assert_eq!(
            group.building_for(at(400).unwrap()),
            Some(TimeDelta::seconds(300))
        );
        // only dropped entries left: nothing is being built, so `-u` hides it
        let gone = MigrationsView {
            jobs: Ok(Vec::new()),
            registry: Ok(vec![entry("N1", 64, "secondary", "dropped", 5)]),
        };
        assert!(gone.definitions(true)[0].is_complete());
    }
}
