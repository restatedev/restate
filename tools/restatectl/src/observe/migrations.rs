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

use std::collections::{BTreeMap, HashMap};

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

    /// How far it is, in percent: 100 once completed.
    pub fn percent(&self) -> f64 {
        match self.state() {
            JobState::Completed => 100.0,
            _ => f64::from(self.progress_percent.unwrap_or(0).min(100)),
        }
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
            .filter(|j| !j.state().is_finished())
            .filter_map(|j| Some((*j, j.eta?)))
            .max_by_key(|(_, eta)| *eta)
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
        cancelled.name = "scope_stats/1".to_owned();
        cancelled.rows_examined = 40;
        cancelled.failures = 1;
        let rows = vec![first, late, cancelled];
        let all = JobGroup::merged(&JobGroup::all(&rows));
        assert_eq!((all.rows_walked(), all.failures()), (100, 1));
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
