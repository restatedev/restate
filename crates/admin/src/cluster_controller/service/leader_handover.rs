// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Decides when the scheduler hands partition leadership to another replica.
//!
//! Leadership moves to a replica only once it is close to the log tail, because the partition has
//! no leader until the new leader has applied the log up to its own announcement. A replica is
//! close enough once the oldest record it has not applied yet was appended less than the maximum
//! catch-up time ago, its time lag (like PostgreSQL's `replay_lag`). To bound the time lag, the
//! cluster controller keeps a short history of the log tails it observed.
//!
//! The current leader keeps leading while a handover is deferred, so a leader switch waits for as
//! long as it takes. A reconfiguration that removes the current leader completes after the
//! maximum wait at the latest. All time comes from the polled cluster state (the cluster
//! controller's own `last_heartbeat_at`), so passes that reuse the same polled state do not
//! advance anything.

use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

use tracing::{info, warn};

use restate_types::cluster::cluster_state::{
    LegacyClusterState, NodeState, PartitionProcessorStatus,
};
use restate_types::config::{AdminOptions, LeaderHandoverPolicy};
use restate_types::identifiers::PartitionId;
use restate_types::logs::{Lsn, SequenceNumber};
use restate_types::time::MillisSinceEpoch;
use restate_types::{PlainNodeId, Version};

/// The leader handover options of one scheduling pass.
#[derive(Debug, Clone, Copy)]
pub struct HandoverOptions {
    pub policy: LeaderHandoverPolicy,
    pub max_catch_up_time: Duration,
    pub max_wait: Duration,
}

impl From<&AdminOptions> for HandoverOptions {
    fn from(options: &AdminOptions) -> Self {
        Self {
            policy: options.leader_handover_policy,
            max_catch_up_time: options.leader_handover_max_catch_up_time.to_std(),
            max_wait: options.leader_handover_max_wait.to_std(),
        }
    }
}

/// The status of the partition's processor on `node`, together with the time the cluster
/// controller received it. `None` if the node is not alive in the polled state or doesn't run the
/// processor.
fn replica_status(
    legacy_cluster_state: &LegacyClusterState,
    node: PlainNodeId,
    partition_id: PartitionId,
) -> Option<(MillisSinceEpoch, &PartitionProcessorStatus)> {
    match legacy_cluster_state.nodes.get(&node)? {
        NodeState::Alive(alive) => Some((
            alive.last_heartbeat_at,
            alive.partitions.get(&partition_id)?,
        )),
        NodeState::Dead(_) => None,
    }
}

/// How far a replica is behind the log tail in time: the age of the oldest record it has not
/// applied yet. The tail is observed once per status poll, so it is only known as a bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeLag {
    /// The oldest record the replica has not applied was appended at most this long ago. Zero if
    /// the replica applied every record of the newest observed tail.
    AtMost(Duration),
    /// The replica has not applied every record of the oldest tail in the history, observed this
    /// long ago.
    MoreThan(Duration),
}

impl fmt::Display for TimeLag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TimeLag::AtMost(duration) => write!(f, "<={}", Secs(*duration)),
            TimeLag::MoreThan(duration) => write!(f, ">{}", Secs(*duration)),
        }
    }
}

/// The log tails of one partition with the time the cluster controller last observed each of
/// them, by its own clock, oldest first.
#[derive(Debug, Clone, Default)]
pub struct TailHistory(VecDeque<(MillisSinceEpoch, Lsn)>);

impl TailHistory {
    /// Records that the tail was `tail` at `at`. Observations at or before the newest one are
    /// ignored, and a tail that did not grow only moves the newest observation's time. Drops the
    /// observations that are older than `window` except for the newest of them: older ones can
    /// only show that a replica is further behind than `window`, which the newest of them shows
    /// as well.
    pub fn record(&mut self, at: MillisSinceEpoch, tail: Lsn, window: Duration) {
        match self.0.back_mut() {
            Some((last_at, _)) if at <= *last_at => return,
            Some((last_at, last_tail)) if tail <= *last_tail => *last_at = at,
            _ => self.0.push_back((at, tail)),
        }
        while self
            .0
            .get(1)
            .is_some_and(|(second_at, _)| at.duration_since(*second_at) >= window)
        {
            self.0.pop_front();
        }
    }

    /// The time lag of a replica that has applied up to `applied`, observed at `at`. `None`
    /// without any observed tail.
    pub fn time_lag(&self, applied: Lsn, at: MillisSinceEpoch) -> Option<TimeLag> {
        let (oldest_at, _) = self.0.front()?;
        let (_, newest_tail) = self.0.back()?;
        if applied.next() >= *newest_tail {
            return Some(TimeLag::AtMost(Duration::ZERO));
        }
        // The latest time at which the replica had applied every record of the tail: the oldest
        // record it misses was appended after that.
        Some(
            match self
                .0
                .iter()
                .rev()
                .find(|(_, tail)| *tail <= applied.next())
            {
                Some((caught_up_at, _)) => TimeLag::AtMost(at.duration_since(*caught_up_at)),
                None => TimeLag::MoreThan(at.duration_since(*oldest_at)),
            },
        )
    }
}

/// What the scheduler knows about a replica's progress in one pass.
#[derive(Debug, Clone, Copy)]
pub struct ReplicaProgress {
    /// When the cluster controller received the replica's status.
    pub observed_at: MillisSinceEpoch,
    /// Records between the replica's applied LSN and the log tail.
    pub lag: Option<u64>,
    pub time_lag: Option<TimeLag>,
}

impl ReplicaProgress {
    /// The replica is close enough to the log tail to take over leadership: it has no lag, or its
    /// time lag is known to be below `max_catch_up_time`.
    pub fn is_close_enough(&self, max_catch_up_time: Duration) -> bool {
        self.lag == Some(0)
            || matches!(
                self.time_lag,
                Some(TimeLag::AtMost(time_lag)) if time_lag < max_catch_up_time
            )
    }
}

/// Progress of the replicas of one partition in one pass.
pub struct Progress<'a> {
    partition_id: PartitionId,
    legacy_cluster_state: &'a LegacyClusterState,
    tail_history: &'a TailHistory,
    tail: Option<Lsn>,
}

impl<'a> Progress<'a> {
    /// The log tail is the highest tail any alive member reports.
    pub fn new(
        partition_id: PartitionId,
        legacy_cluster_state: &'a LegacyClusterState,
        tail_history: &'a TailHistory,
        alive_members: impl Iterator<Item = PlainNodeId>,
    ) -> Self {
        let tail = alive_members
            .filter_map(|node| {
                replica_status(legacy_cluster_state, node, partition_id)?
                    .1
                    .target_tail_lsn
            })
            .max();
        Self {
            partition_id,
            legacy_cluster_state,
            tail_history,
            tail,
        }
    }

    pub fn of(&self, node: PlainNodeId) -> Option<ReplicaProgress> {
        let (observed_at, status) =
            replica_status(self.legacy_cluster_state, node, self.partition_id)?;
        let applied = status.last_applied_log_lsn;
        Some(ReplicaProgress {
            observed_at,
            lag: lag(self.tail, applied),
            time_lag: applied.and_then(|applied| self.tail_history.time_lag(applied, observed_at)),
        })
    }

    pub fn lag(&self, node: PlainNodeId) -> Option<u64> {
        self.of(node)?.lag
    }

    /// The node with the smallest lag. Nodes with unknown lag rank last; ties go to the first
    /// node.
    pub fn least_lagging(&self, nodes: impl Iterator<Item = PlainNodeId>) -> Option<PlainNodeId> {
        nodes.min_by_key(|node| {
            let lag = self.lag(*node);
            (lag.is_none(), lag)
        })
    }

    /// The node that reports leader mode, the one with the highest observed leader epoch if
    /// several do.
    pub fn leading(&self, nodes: impl Iterator<Item = PlainNodeId>) -> Option<PlainNodeId> {
        nodes
            .filter(|node| {
                self.legacy_cluster_state
                    .runs_partition_processor_leader(node, &self.partition_id)
            })
            .max_by_key(|node| {
                replica_status(self.legacy_cluster_state, *node, self.partition_id)
                    .and_then(|(_, status)| status.last_observed_leader_epoch)
            })
    }

    /// Displays the lags of the given nodes, e.g. `[N1: 500, N2: unknown]`.
    pub fn display_lags(&self, nodes: impl Iterator<Item = PlainNodeId>) -> impl fmt::Display {
        let lags: Vec<_> = nodes.map(|node| (node, self.lag(node))).collect();
        fmt::from_fn(move |f| {
            f.write_str("[")?;
            for (i, (node, lag)) in lags.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{node}: {}", OrUnknown(*lag))?;
            }
            f.write_str("]")
        })
    }
}

/// Records between `applied` and the log tail, the formula of the applied LSN lag gauge.
fn lag(tail: Option<Lsn>, applied: Option<Lsn>) -> Option<u64> {
    Some(tail?.prev().as_u64().saturating_sub(applied?.as_u64()))
}

/// Handover state of one partition. All of it is in memory and starts empty whenever this node
/// becomes the cluster controller leader.
#[derive(Debug, Clone, Default)]
pub struct PartitionHandover {
    pub tail_history: TailHistory,
    /// Deferred switch of the target leader to the preferred replica.
    pub leader_switch: Option<Deferral>,
    /// Deferred completion of a reconfiguration that removes the current leader.
    pub reconfiguration: Option<Deferral>,
}

impl PartitionHandover {
    /// Records the highest tail that a member reports, at the newest time the cluster controller
    /// received one of these reports.
    pub fn observe_tail(
        &mut self,
        partition_id: PartitionId,
        members: impl Iterator<Item = PlainNodeId>,
        legacy_cluster_state: &LegacyClusterState,
        options: &HandoverOptions,
    ) {
        let observed = members
            .filter_map(|node| {
                let (at, status) = replica_status(legacy_cluster_state, node, partition_id)?;
                Some((at, status.target_tail_lsn?))
            })
            .reduce(|(at, tail), (other_at, other_tail)| (at.max(other_at), tail.max(other_tail)));
        if let Some((at, tail)) = observed {
            self.tail_history
                .record(at, tail, options.max_catch_up_time);
        }
    }
}

/// What is deferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoverKind {
    LeaderSwitch,
    Reconfiguration,
}

impl fmt::Display for HandoverKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            HandoverKind::LeaderSwitch => "leader switch",
            HandoverKind::Reconfiguration => "reconfiguration completion",
        })
    }
}

/// Why a handover proceeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProceedReason {
    CloseEnoughAtFirstCheck,
    CloseEnough,
    LagUnknown,
    MaxWaitReached,
}

impl fmt::Display for ProceedReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ProceedReason::CloseEnoughAtFirstCheck => "close enough at the first check",
            ProceedReason::CloseEnough => "close enough",
            ProceedReason::LagUnknown => "lag unknown",
            ProceedReason::MaxWaitReached => "maximum wait reached",
        })
    }
}

/// Why a deferral was dropped without proceeding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    LeadershipFrozen,
    PolicyImmediate,
    NoLeader,
    LeaderDied,
    LeaderNotLeading,
    LeaderIsPreferred,
    LeaderInNewReplicaSet,
    CandidateNotPreferred,
    ConfigurationChanged,
    ReconfigurationNotReady,
    ReconfigurationUngated,
}

impl fmt::Display for DropReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            DropReason::LeadershipFrozen => "leadership frozen",
            DropReason::PolicyImmediate => "leader handover policy is immediate",
            DropReason::NoLeader => "no current leader",
            DropReason::LeaderDied => "current leader died",
            DropReason::LeaderNotLeading => "current leader stopped leading",
            DropReason::LeaderIsPreferred => "current leader is the preferred replica again",
            DropReason::LeaderInNewReplicaSet => {
                "current leader is a member of the new replica set"
            }
            DropReason::CandidateNotPreferred => "candidate is no longer the preferred replica",
            DropReason::ConfigurationChanged => "replica set or pending reconfiguration changed",
            DropReason::ReconfigurationNotReady => "reconfiguration no longer ready to complete",
            DropReason::ReconfigurationUngated => {
                "new replica set empty or all current workers disabled"
            }
        })
    }
}

/// Versions of the current and the pending partition configuration.
pub type ConfigurationVersions = (Version, Option<Version>);

/// The inputs of one pass of a handover decision.
pub struct Context {
    pub partition_id: PartitionId,
    pub kind: HandoverKind,
    pub leader: PlainNodeId,
    pub candidate: PlainNodeId,
    pub versions: ConfigurationVersions,
}

/// A deferred handover.
#[derive(Debug, Clone)]
pub struct Deferral {
    candidate: PlainNodeId,
    versions: ConfigurationVersions,
    since: MillisSinceEpoch,
    warned: bool,
}

impl Deferral {
    pub fn candidate(&self) -> PlainNodeId {
        self.candidate
    }
}

/// Drops the deferral, if there is one, and logs why.
pub fn drop_deferral(
    deferral: &mut Option<Deferral>,
    partition_id: PartitionId,
    kind: HandoverKind,
    leader: Option<PlainNodeId>,
    reason: DropReason,
) {
    if let Some(dropped) = deferral.take() {
        info!(
            %partition_id,
            leader = %OrUnknown(leader),
            candidate = %dropped.candidate,
            %reason,
            "Dropped deferred {kind}"
        );
    }
}

/// Decides whether the handover to `ctx.candidate`, whose progress is `progress`, proceeds in
/// this pass: returns why, or `None` to keep the current leader. Starts a deferral when the
/// candidate is not close enough, and clears it when the handover proceeds. The candidate of a
/// reconfiguration may change while it is deferred; the wait continues.
pub fn evaluate(
    deferral: &mut Option<Deferral>,
    ctx: &Context,
    progress: Option<&ReplicaProgress>,
    options: &HandoverOptions,
) -> Option<ProceedReason> {
    if deferral
        .as_ref()
        .is_some_and(|d| d.versions != ctx.versions)
    {
        drop_deferral(
            deferral,
            ctx.partition_id,
            ctx.kind,
            Some(ctx.leader),
            DropReason::ConfigurationChanged,
        );
    }

    let reason = match progress.filter(|p| p.lag.is_some()) {
        None => Some(ProceedReason::LagUnknown),
        Some(p) if p.is_close_enough(options.max_catch_up_time) => Some(if deferral.is_some() {
            ProceedReason::CloseEnough
        } else {
            ProceedReason::CloseEnoughAtFirstCheck
        }),
        Some(p) => defer(deferral, ctx, p, options),
    };

    if let Some(reason) = reason {
        let deferred = deferral.take();
        info!(
            partition_id = %ctx.partition_id,
            leader = %ctx.leader,
            candidate = %ctx.candidate,
            %reason,
            lag = %OrUnknown(progress.and_then(|p| p.lag)),
            time_lag = %OrUnknown(progress.and_then(|p| p.time_lag)),
            deferred_for = deferred
                .zip(progress)
                .map(|(d, p)| display(Secs(p.observed_at.duration_since(d.since)))),
            "Proceeding with {}",
            ctx.kind
        );
    }
    reason
}

/// Starts or continues the deferral of a candidate that is not close enough. A reconfiguration
/// proceeds once it waited for the maximum wait; a leader switch keeps waiting and warns once.
fn defer(
    deferral: &mut Option<Deferral>,
    ctx: &Context,
    progress: &ReplicaProgress,
    options: &HandoverOptions,
) -> Option<ProceedReason> {
    let d = deferral.get_or_insert_with(|| {
        info!(
            partition_id = %ctx.partition_id,
            leader = %ctx.leader,
            candidate = %ctx.candidate,
            lag = %OrUnknown(progress.lag),
            time_lag = %OrUnknown(progress.time_lag),
            "Deferring {}: candidate is not close enough to the log tail",
            ctx.kind
        );
        Deferral {
            candidate: ctx.candidate,
            versions: ctx.versions,
            since: progress.observed_at,
            warned: false,
        }
    });
    d.candidate = ctx.candidate;

    let deferred_for = progress.observed_at.duration_since(d.since);
    if deferred_for < options.max_wait {
        return None;
    }
    match ctx.kind {
        HandoverKind::Reconfiguration => Some(ProceedReason::MaxWaitReached),
        HandoverKind::LeaderSwitch => {
            if !d.warned {
                d.warned = true;
                warn!(
                    partition_id = %ctx.partition_id,
                    leader = %ctx.leader,
                    candidate = %ctx.candidate,
                    lag = %OrUnknown(progress.lag),
                    time_lag = %OrUnknown(progress.time_lag),
                    deferred_for = %Secs(deferred_for),
                    "Leader switch is still deferred: the preferred replica does not catch up with the log, the current leader keeps leading"
                );
            }
            None
        }
    }
}

/// Displays an optional value, `unknown` if it is missing.
pub struct OrUnknown<T>(pub Option<T>);

impl<T: fmt::Display> fmt::Display for OrUnknown<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(value) => value.fmt(f),
            None => f.write_str("unknown"),
        }
    }
}

/// Displays a duration in seconds.
struct Secs(Duration);

impl fmt::Display for Secs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:.1}s", self.0.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N1: PlainNodeId = PlainNodeId::new(1);
    const N2: PlainNodeId = PlainNodeId::new(2);

    fn options() -> HandoverOptions {
        HandoverOptions {
            policy: LeaderHandoverPolicy::CatchUpTime,
            max_catch_up_time: Duration::from_secs(3),
            max_wait: Duration::from_secs(60),
        }
    }

    fn secs(secs: u64) -> MillisSinceEpoch {
        MillisSinceEpoch::new(1_000_000 + secs * 1000)
    }

    /// One pass for candidate N2 of a handover away from N1, observed at `at` seconds with the
    /// given lag and time lag. Every pass is evaluated twice, like the scheduler does, and the
    /// second evaluation must not change anything.
    fn pass(
        deferral: &mut Option<Deferral>,
        kind: HandoverKind,
        at: u64,
        lag: Option<u64>,
        time_lag: Option<TimeLag>,
    ) -> Option<ProceedReason> {
        let ctx = Context {
            partition_id: PartitionId::MIN,
            kind,
            leader: N1,
            candidate: N2,
            versions: (Version::MIN, None),
        };
        let progress = ReplicaProgress {
            observed_at: secs(at),
            lag,
            time_lag,
        };
        let reason = evaluate(deferral, &ctx, Some(&progress), &options());
        if reason.is_none() {
            let since = deferral.as_ref().map(|d| d.since);
            assert_eq!(evaluate(deferral, &ctx, Some(&progress), &options()), None);
            assert_eq!(deferral.as_ref().map(|d| d.since), since);
        }
        reason
    }

    #[test]
    fn tail_history_bounds_the_time_lag() {
        let window = Duration::from_secs(3);
        let mut history = TailHistory::default();
        let at_most = |secs| Some(TimeLag::AtMost(Duration::from_secs(secs)));
        let more_than = |secs| Some(TimeLag::MoreThan(Duration::from_secs(secs)));
        assert_eq!(history.time_lag(Lsn::new(100), secs(0)), None);

        history.record(secs(0), Lsn::new(101), window);
        // applied the newest tail, or behind the only tail
        assert_eq!(history.time_lag(Lsn::new(100), secs(0)), at_most(0));
        assert_eq!(history.time_lag(Lsn::new(50), secs(1)), more_than(1));

        // an observation that is not newer is ignored, a tail that did not grow moves its time
        history.record(secs(0), Lsn::new(501), window);
        history.record(secs(1), Lsn::new(101), window);
        assert_eq!(history.0.len(), 1);
        history.record(secs(2), Lsn::new(201), window);
        history.record(secs(3), Lsn::new(301), window);
        // the replica applied tail 201, which was the tail until 2 s, and tail 101 until 1 s
        assert_eq!(history.time_lag(Lsn::new(250), secs(3)), at_most(1));
        assert_eq!(history.time_lag(Lsn::new(100), secs(3)), at_most(2));

        // observations older than the window are dropped except for the newest of them
        history.record(secs(6), Lsn::new(401), window);
        assert_eq!(history.0.len(), 2);
        assert_eq!(history.time_lag(Lsn::new(250), secs(6)), more_than(3));
        assert_eq!(history.time_lag(Lsn::new(300), secs(6)), at_most(3));
    }

    #[test]
    fn close_enough() {
        let progress = |lag, time_lag| ReplicaProgress {
            observed_at: secs(0),
            lag: Some(lag),
            time_lag,
        };
        let millis = Duration::from_millis;
        let max = Duration::from_secs(3);
        // no lag is close enough even without a time lag
        assert!(progress(0, None).is_close_enough(max));
        assert!(!progress(1_000, None).is_close_enough(max));
        assert!(progress(1_000, Some(TimeLag::AtMost(millis(2_999)))).is_close_enough(max));
        assert!(!progress(1_000, Some(TimeLag::AtMost(millis(3_000)))).is_close_enough(max));
        // a replica behind the whole history is not close enough, even while the history is
        // shorter than the maximum catch-up time
        assert!(!progress(1_000, Some(TimeLag::MoreThan(millis(1_000)))).is_close_enough(max));
    }

    #[test]
    fn leader_switch_waits_until_close_enough() {
        use HandoverKind::LeaderSwitch;
        let far = Some(TimeLag::MoreThan(Duration::from_secs(3)));
        let close = Some(TimeLag::AtMost(Duration::from_secs(1)));

        let mut deferral = None;
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 0, Some(0), None),
            Some(ProceedReason::CloseEnoughAtFirstCheck)
        );
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 0, None, None),
            Some(ProceedReason::LagUnknown)
        );

        // far behind: deferred beyond the maximum wait, warning once
        assert_eq!(pass(&mut deferral, LeaderSwitch, 0, Some(9_000), far), None);
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 59, Some(9_000), far),
            None
        );
        assert!(!deferral.as_ref().unwrap().warned);
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 60, Some(9_000), far),
            None
        );
        assert!(deferral.as_ref().unwrap().warned);
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 600, Some(9_000), far),
            None
        );
        assert_eq!(
            pass(&mut deferral, LeaderSwitch, 601, Some(100), close),
            Some(ProceedReason::CloseEnough)
        );
        assert!(deferral.is_none());
    }

    #[test]
    fn reconfiguration_proceeds_after_the_maximum_wait() {
        use HandoverKind::Reconfiguration;
        let far = Some(TimeLag::MoreThan(Duration::from_secs(3)));

        let mut deferral = None;
        assert_eq!(
            pass(&mut deferral, Reconfiguration, 10, Some(9_000), far),
            None
        );
        assert_eq!(
            pass(&mut deferral, Reconfiguration, 69, Some(9_000), far),
            None
        );
        // a changed configuration starts the wait over
        let restarted = Context {
            partition_id: PartitionId::MIN,
            kind: Reconfiguration,
            leader: N1,
            candidate: N2,
            versions: (Version::MIN.next(), None),
        };
        let progress = ReplicaProgress {
            observed_at: secs(69),
            lag: Some(9_000),
            time_lag: far,
        };
        assert_eq!(
            evaluate(&mut deferral, &restarted, Some(&progress), &options()),
            None
        );
        assert_eq!(deferral.as_ref().unwrap().since, secs(69));
        assert_eq!(
            evaluate(
                &mut deferral,
                &restarted,
                Some(&ReplicaProgress {
                    observed_at: secs(129),
                    ..progress
                }),
                &options()
            ),
            Some(ProceedReason::MaxWaitReached)
        );
        assert!(deferral.is_none());
    }
}
