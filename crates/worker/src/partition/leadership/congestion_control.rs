// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use enum_map::{Enum, EnumMap};
use metrics::{counter, gauge};
use tokio::time::Instant;

use restate_types::config::{SelfProposerCongestionControl, SelfProposerCongestionControlMode};
use restate_types::sharding::PartitionId;
use restate_wal_protocol::v2::CommandKind;

use super::self_proposer_scheduler::SelfProposerSchedulerFlow;
use crate::metric_definitions::{
    PARTITION_LABEL, SELF_PROPOSER_CONGESTION_CONTROL_BACKGROUND_LIMIT,
    SELF_PROPOSER_CONGESTION_CONTROL_GATED, SELF_PROPOSER_CONGESTION_CONTROL_LIMIT,
};

/// Every class is held within congestion control's limit on records in flight, and some further:
/// - Latency flows may use the whole limit, and a share of it is kept free for them.
/// - Regular and background flows together may use what the latency share leaves.
/// - Background flows may use up to their own share of the whole limit (and never more than the
///   regular and background flows may use together), and are further paced by the time their
///   records take to apply (see [`BackgroundPacer`]).
///
/// A flow is checked before it proposes, so its batch may go past these by up to its own size.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
pub enum FlowClass {
    /// Flows that are latency sensitive, such as the network service. They're prioritized, so they
    /// don't wait behind the other flows during a Bifrost slowdown.
    Latency,
    /// Most flows.
    #[default]
    Regular,
    /// Work that can be deferred, such as the cleaner's.
    Background,
}

/// Sets the limit on records in flight.
enum Controller {
    Static { limit: usize },
}

impl Controller {
    fn limit(&self) -> usize {
        match self {
            Self::Static { limit } => *limit,
        }
    }
}

/// Splits the controller's limit into a share per class.
pub struct CongestionControl {
    controller: Controller,
    classes: EnumMap<SelfProposerSchedulerFlow, FlowClass>,
    latency_share: f64,
    background_share: f64,
    // The records each class may have in flight, as of the controller's current limit.
    shares: EnumMap<FlowClass, usize>,
    // The records the non-latency classes may have in flight together.
    non_latency_limit: usize,
    // None when there are no background flows.
    background_pacer: Option<BackgroundPacer>,
    metrics: CongestionControlMetrics,
}

impl CongestionControl {
    /// Returns `None` if congestion control is disabled.
    pub fn new(opts: &SelfProposerCongestionControl, partition_id: PartitionId) -> Option<Self> {
        let controller = match opts.mode {
            SelfProposerCongestionControlMode::Disabled => return None,
            SelfProposerCongestionControlMode::Static { limit } => {
                Controller::Static { limit: limit.get() }
            }
        };
        let classes = EnumMap::from_fn(|flow| {
            if opts.latency_flows.contains(&flow) {
                FlowClass::Latency
            } else if opts.background_flows.contains(&flow) {
                FlowClass::Background
            } else {
                FlowClass::Regular
            }
        });
        let background_pacer = classes
            .values()
            .any(|class| *class == FlowClass::Background)
            .then(|| BackgroundPacer::new(partition_id, Instant::now()));

        let mut cc = Self {
            controller,
            classes,
            latency_share: opts.latency_share,
            background_share: opts.background_share,
            shares: EnumMap::default(),
            non_latency_limit: 0,
            background_pacer,
            metrics: CongestionControlMetrics::new(partition_id),
        };
        cc.update_shares();
        Some(cc)
    }

    pub fn classes(&self) -> EnumMap<SelfProposerSchedulerFlow, FlowClass> {
        self.classes
    }

    /// Whether `flow` may propose, given the records in flight per class and overall. Called for
    /// ready flows, to also account the time they're held back.
    pub fn admits(
        &mut self,
        flow: SelfProposerSchedulerFlow,
        class_inflight: &EnumMap<FlowClass, usize>,
        total_inflight: usize,
    ) -> bool {
        let class = self.classes[flow];
        let admitted = self.within_share(class, class_inflight, total_inflight)
            && (class != FlowClass::Background
                || self
                    .background_pacer
                    .as_ref()
                    .is_none_or(|pacer| pacer.admits(class_inflight[FlowClass::Background])));
        self.metrics.on_gate_checked(flow, !admitted);
        admitted
    }

    /// Rechecks the flows that are held back, once records in flight dropped. Only that ends a
    /// flow's wait, so its gated time stops right then, even if the scheduler doesn't check it yet.
    pub fn on_inflight_dropped(
        &mut self,
        class_inflight: &EnumMap<FlowClass, usize>,
        total_inflight: usize,
    ) {
        for (flow, since) in self.metrics.gated_since {
            if since.is_some() {
                self.admits(flow, class_inflight, total_inflight);
            }
        }
    }

    /// Returns a timing collector for the next apply batch if any background flow is paced.
    pub fn apply_feedback(&self) -> Option<ApplyBatchFeedback> {
        self.background_pacer.as_ref()?;
        Some(ApplyBatchFeedback {
            classes: self.classes,
            background: AppliedRecords::default(),
            foreground: AppliedRecords::default(),
        })
    }

    /// Updates background pacing with the apply and commit times of the completed batch.
    pub fn on_apply_batch(&mut self, feedback: &ApplyBatchFeedback) {
        if let Some(pacer) = &mut self.background_pacer {
            pacer.on_applied(
                Instant::now(),
                feedback.background,
                feedback.foreground.duration,
            );
        }
    }

    /// Returns when a gated background flow could next become eligible purely due to time passing
    /// (when its rest period ends). Returns `None` if unblocking requires in-flight records to
    /// finish applying, which already wakes the scheduler.
    pub fn next_wakeup(
        &self,
        class_inflight: &EnumMap<FlowClass, usize>,
        total_inflight: usize,
    ) -> Option<Instant> {
        let pacer = self.background_pacer.as_ref()?;
        let held_back =
            self.metrics.gated_since.iter().any(|(flow, since)| {
                since.is_some() && self.classes[flow] == FlowClass::Background
            });
        // Only records being applied lift a held back share.
        if !held_back || !self.within_share(FlowClass::Background, class_inflight, total_inflight) {
            return None;
        }
        pacer.next_wakeup(class_inflight[FlowClass::Background])
    }

    /// Whether `class` is within its share of the controller's limit.
    fn within_share(
        &self,
        class: FlowClass,
        class_inflight: &EnumMap<FlowClass, usize>,
        total_inflight: usize,
    ) -> bool {
        total_inflight < self.controller.limit()
            && class_inflight[class] < self.shares[class]
            && (class == FlowClass::Latency
                || total_inflight - class_inflight[FlowClass::Latency] < self.non_latency_limit)
    }

    /// Splits the controller's current limit into the class shares. A class with flows gets at
    /// least one record and one without gets none.
    fn update_shares(&mut self) {
        let limit = self.controller.limit();
        let share = |class: FlowClass, fraction: f64| {
            if self.classes.values().any(|c| *c == class) {
                ((limit as f64 * fraction).round() as usize).max(1)
            } else {
                0
            }
        };
        let latency_reserved = share(FlowClass::Latency, self.latency_share);
        let background = share(FlowClass::Background, self.background_share);
        self.non_latency_limit = limit.saturating_sub(latency_reserved).max(1);
        self.shares = EnumMap::from_fn(|class| match class {
            FlowClass::Latency => limit,
            FlowClass::Regular => self.non_latency_limit,
            FlowClass::Background => background,
        });
        if let Some(pacer) = &mut self.background_pacer {
            pacer.max_limit = background.min(self.non_latency_limit);
            pacer.update_limit();
        }
        self.metrics.limit.set(limit as f64);
    }
}

// The time a background record is assumed to take to apply before any was applied: an upper
// estimate, so that a backlog of purges a new leader finds starts slow while its cache is cold.
const INITIAL_BACKGROUND_APPLY_TIME: Duration = Duration::from_millis(5);
// Target fraction of the processor's apply time that background work may use. Background flows
// get the remaining headroom under `TARGET_LOAD` (`TARGET_LOAD - foreground_load`), clamped to
// `[MIN_SHARE, MAX_SHARE]`: 50% when foreground load is <= 30%, tapering down to 10% when
// foreground load reaches 70% or more.
const MIN_SHARE: f64 = 0.1;
const MAX_SHARE: f64 = 0.5;
const TARGET_LOAD: f64 = 0.8;
// Target total apply time for in-flight background records (5 ms at `MIN_SHARE`, scaling up to
// 20 ms at `MAX_SHARE`). Bounds how long foreground commands wait behind queued background
// records.
const MIN_BUDGET: Duration = Duration::from_millis(5);
const MAX_BUDGET: Duration = Duration::from_millis(20);
// The longest rest, so that a stall while applying doesn't stop the background flows for long.
const MAX_REST: Duration = Duration::from_secs(5);
// The time over which the load of the other flows is averaged.
const LOAD_PERIOD: Duration = Duration::from_secs(1);

/// Paces background flows based on how long their records take to apply, using only spare
/// partition-processor capacity while bounding head-of-line delay for foreground commands:
/// - **Share.** `foreground_load` is the fraction of wall time spent applying non-background
///   commands over a ~1 s exponentially decayed window. Background flows get the spare capacity up
///   to 80% total utilization, clamped to `[10%, 50%]`.
/// - **In-flight limit.** In-flight background records are capped to fit within an apply-time
///   budget (scaling from 5 ms at 10% share to 20 ms at 50% share), using an EWMA of per-record
///   apply time seeded at 5 ms. The limit is clamped between `1` and `background-share * limit`.
/// - **Duty cycle.** After background records spend `d` applying, further background proposals
///   rest for `d * (1 - share) / share` (capped at 5 s). For example, 10 ms purges run 1 at a
///   time every ~100 ms under heavy load (10% share), and 2 at a time every ~40 ms when idle
///   (20 ms applying, 20 ms resting at 50% share). If storage slows down, rest times scale up
///   automatically.
struct BackgroundPacer {
    // Upper bound on `limit`, from the background share of congestion control's limit.
    max_limit: usize,
    // Maximum background records allowed in flight, as of the last update.
    limit: usize,
    // EWMA of the time a background record takes to apply, including its share of the commit.
    avg_apply_time: Duration,
    // Exponentially decayed fraction of wall time spent applying foreground records, as of
    // `last_applied`.
    foreground_load: f64,
    last_applied: Instant,
    rest_until: Instant,
    limit_gauge: metrics::Gauge,
}

impl BackgroundPacer {
    fn new(partition_id: PartitionId, now: Instant) -> Self {
        Self {
            max_limit: 1,
            limit: 1,
            avg_apply_time: INITIAL_BACKGROUND_APPLY_TIME,
            foreground_load: 0.0,
            last_applied: now,
            rest_until: now,
            limit_gauge: gauge!(SELF_PROPOSER_CONGESTION_CONTROL_BACKGROUND_LIMIT, PARTITION_LABEL => partition_id.to_string()),
        }
    }

    fn admits(&self, background_inflight: usize) -> bool {
        background_inflight < self.limit && Instant::now() >= self.rest_until
    }

    fn on_applied(&mut self, now: Instant, background: AppliedRecords, foreground: Duration) {
        // Decays by a factor of e every `LOAD_PERIOD`, so a steady foreground load converges to
        // its true share.
        let elapsed = now.saturating_duration_since(self.last_applied);
        let decay = (-elapsed.as_secs_f64() / LOAD_PERIOD.as_secs_f64()).exp();
        self.foreground_load = (self.foreground_load * decay
            + foreground.as_secs_f64() / LOAD_PERIOD.as_secs_f64())
        .min(1.0);
        self.last_applied = now;
        if let Ok(records) = u32::try_from(background.records)
            && records > 0
        {
            let apply_time_per_record = background.duration / records;
            // EWMA: retain 70% of the previous estimate and take 30% from this batch's sample.
            self.avg_apply_time = (self.avg_apply_time * 7 + apply_time_per_record * 3) / 10;
            let share = self.share();
            let rest = background.duration.mul_f64((1.0 - share) / share);
            self.rest_until = (self.rest_until.max(now) + rest).min(now + MAX_REST);
        }
        self.update_limit();
    }

    /// Returns the end of the current rest period if `limit` has room, or `None` if `limit` is
    /// reached (which only clears when in-flight records are applied). The returned instant may
    /// already be in the past if the rest ended since the flow was last checked.
    fn next_wakeup(&self, background_inflight: usize) -> Option<Instant> {
        (background_inflight < self.limit).then_some(self.rest_until)
    }

    fn share(&self) -> f64 {
        (TARGET_LOAD - self.foreground_load).clamp(MIN_SHARE, MAX_SHARE)
    }

    fn update_limit(&mut self) {
        let budget = MIN_BUDGET
            + (MAX_BUDGET - MIN_BUDGET)
                .mul_f64((self.share() - MIN_SHARE) / (MAX_SHARE - MIN_SHARE));
        self.limit = usize::try_from(budget.as_nanos() / self.avg_apply_time.as_nanos().max(1))
            .unwrap_or(usize::MAX)
            .clamp(1, self.max_limit.max(1));
        self.limit_gauge.set(self.limit as f64);
    }
}

impl Drop for BackgroundPacer {
    fn drop(&mut self) {
        self.limit_gauge.set(0.0);
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct AppliedRecords {
    records: usize,
    duration: Duration,
}

/// The time the partition processor took to apply a batch of commands, split into the background
/// flows' commands and the others, including each command's share of the batch's commit.
#[derive(Debug)]
pub struct ApplyBatchFeedback {
    classes: EnumMap<SelfProposerSchedulerFlow, FlowClass>,
    background: AppliedRecords,
    // Also the commands that no flow of this leader proposed, such as messages from other
    // partitions.
    foreground: AppliedRecords,
}

impl ApplyBatchFeedback {
    /// Notes a command that `flow` proposed (if any of this leader's), which took `duration` to
    /// apply.
    pub fn on_applied(&mut self, flow: Option<SelfProposerSchedulerFlow>, duration: Duration) {
        let applied = match flow {
            Some(flow) if self.classes[flow] == FlowClass::Background => &mut self.background,
            _ => &mut self.foreground,
        };
        applied.records += 1;
        applied.duration += duration;
    }

    /// Charges the batch's commit, which took `duration`, to its commands, in proportion to the
    /// time they took to apply, or to their number if that's zero.
    pub fn on_committed(&mut self, duration: Duration) {
        let (background, foreground) = (self.background, self.foreground);
        let applied = background.duration + foreground.duration;
        let weight = if applied.is_zero() {
            background.records as f64 / (background.records + foreground.records).max(1) as f64
        } else {
            background.duration.as_secs_f64() / applied.as_secs_f64()
        };
        let charged = duration.mul_f64(weight);
        self.background.duration += charged;
        self.foreground.duration += duration.saturating_sub(charged);
    }
}

/// The flow of a leader that proposes commands of `kind`, if any, given whether the command was
/// `self_proposed` and whether the state machine found it to be one of the cleaner's purges.
pub fn proposing_flow(
    kind: CommandKind,
    self_proposed: bool,
    is_cleaner_purge: bool,
) -> Option<SelfProposerSchedulerFlow> {
    if is_cleaner_purge {
        return Some(SelfProposerSchedulerFlow::Cleaner);
    }
    Some(match kind {
        CommandKind::InvokerEffect => SelfProposerSchedulerFlow::Invoker,
        CommandKind::Timer => SelfProposerSchedulerFlow::Timer,
        CommandKind::TruncateOutbox => SelfProposerSchedulerFlow::Shuffle,
        CommandKind::UpsertSchema => SelfProposerSchedulerFlow::UpsertSchema,
        CommandKind::UpsertRuleBook => SelfProposerSchedulerFlow::UpsertRuleBook,
        CommandKind::UpdatePartitionDurability => SelfProposerSchedulerFlow::PartitionMaintenance,
        CommandKind::VQSchedulerDecisions => SelfProposerSchedulerFlow::Scheduler,
        // Requests sent to the partition that the leader proposes on their behalf.
        _ if self_proposed => SelfProposerSchedulerFlow::NetworkService,
        _ => return None,
    })
}

struct CongestionControlMetrics {
    limit: metrics::Gauge,
    gated_micros: EnumMap<SelfProposerSchedulerFlow, metrics::Counter>,
    // Since when each flow has been held back, as of the last time it was checked.
    gated_since: EnumMap<SelfProposerSchedulerFlow, Option<Instant>>,
}

impl CongestionControlMetrics {
    fn new(partition_id: PartitionId) -> Self {
        let partition = partition_id.to_string();
        Self {
            limit: gauge!(SELF_PROPOSER_CONGESTION_CONTROL_LIMIT, PARTITION_LABEL => partition.clone()),
            gated_micros: EnumMap::from_fn(
                |flow: SelfProposerSchedulerFlow| counter!(SELF_PROPOSER_CONGESTION_CONTROL_GATED, PARTITION_LABEL => partition.clone(), "flow" => <&'static str>::from(flow)),
            ),
            gated_since: EnumMap::default(),
        }
    }

    /// Accounts the time `flow` was held back since the last check.
    fn on_gate_checked(&mut self, flow: SelfProposerSchedulerFlow, gated: bool) {
        let since = &mut self.gated_since[flow];
        if !gated && since.is_none() {
            return;
        }
        let now = Instant::now();
        if let Some(since) = since.replace(now) {
            self.gated_micros[flow].increment(now.duration_since(since).as_micros() as u64);
        }
        if !gated {
            *since = None;
        }
    }
}

impl Drop for CongestionControlMetrics {
    fn drop(&mut self) {
        self.limit.set(0.0);
    }
}

#[cfg(test)]
impl CongestionControl {
    pub(super) fn is_gated(&self, flow: SelfProposerSchedulerFlow) -> bool {
        self.metrics.gated_since[flow].is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use enum_map::{EnumMap, enum_map};
    use tokio::time::{Instant, advance};

    use restate_types::config::SelfProposerCongestionControl;
    use restate_types::sharding::PartitionId;
    use restate_wal_protocol::v2::CommandKind;

    use super::{AppliedRecords, ApplyBatchFeedback, CongestionControl, FlowClass, proposing_flow};
    use crate::partition::leadership::self_proposer_scheduler::SelfProposerSchedulerFlow as Flow;

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn congestion_control() -> CongestionControl {
        CongestionControl::new(
            &SelfProposerCongestionControl::default(),
            PartitionId::new_unchecked(1),
        )
        .expect("enabled by default")
    }

    fn inflight(latency: usize, regular: usize, background: usize) -> EnumMap<FlowClass, usize> {
        enum_map! {
            FlowClass::Latency => latency,
            FlowClass::Regular => regular,
            FlowClass::Background => background,
        }
    }

    fn admits(cc: &mut CongestionControl, flow: Flow, inflight: EnumMap<FlowClass, usize>) -> bool {
        cc.admits(flow, &inflight, inflight.values().sum())
    }

    fn applied(cc: &CongestionControl, records: &[(Flow, Duration)]) -> ApplyBatchFeedback {
        let mut feedback = cc.apply_feedback().expect("the cleaner is paced");
        for (flow, took) in records {
            feedback.on_applied(Some(*flow), *took);
        }
        feedback
    }

    #[restate_core::test(start_paused = true)]
    async fn background_follows_apply_cost() {
        let mut cc = congestion_control();
        let idle = inflight(0, 0, 0);

        // Before anything was applied, a background record is assumed to take 5 ms, and with no
        // load the limit fits 20 ms of them, whatever else is in flight.
        assert!(admits(&mut cc, Flow::Cleaner, inflight(0, 5, 3)));
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 4)));

        // The first batch charges 400 ms of invoker apply time, so foreground load is
        // 400 ms / `LOAD_PERIOD` (1 s) = 0.4. The cleaner gets `TARGET_LOAD` (0.8) - 0.4 = 0.4,
        // within the `MIN_SHARE` and `MAX_SHARE` bounds (0.1 and 0.5).
        // A 10 ms purge rests for 10 ms * (1 - 0.4) / 0.4 = 15 ms. Only the cleaner waits.
        // The per-record EWMA starts at `INITIAL_BACKGROUND_APPLY_TIME` (5 ms) and updates to
        // 0.7 * 5 ms + 0.3 * 10 ms = 6.5 ms. Interpolating from `MIN_BUDGET` (5 ms) to
        // `MAX_BUDGET` (20 ms) gives 5 ms + (20 ms - 5 ms) * (0.4 - 0.1) / (0.5 - 0.1)
        // = 16.25 ms. Dividing by 6.5 ms and rounding down gives a limit of 2 records in flight.
        let start = Instant::now();
        cc.on_apply_batch(&applied(
            &cc,
            &[(Flow::Cleaner, ms(10)), (Flow::Invoker, ms(400))],
        ));
        assert!(!admits(&mut cc, Flow::Cleaner, idle));
        assert!(admits(&mut cc, Flow::Invoker, idle));
        let wakeup = cc.next_wakeup(&idle, 0).expect("resting");
        assert!((wakeup - start).abs_diff(ms(15)) < Duration::from_micros(1));
        advance(ms(14)).await;
        assert!(!admits(&mut cc, Flow::Cleaner, idle));
        advance(ms(2)).await;
        assert!(admits(&mut cc, Flow::Cleaner, inflight(0, 0, 1)));
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 2)));

        // Under full load, the cleaner keeps to 10%: the same purge rests 90 ms, and one record at a
        // time fits into the budget of 5 ms.
        cc.on_apply_batch(&applied(
            &cc,
            &[(Flow::Cleaner, ms(10)), (Flow::Invoker, ms(700))],
        ));
        advance(ms(89)).await;
        assert!(!admits(&mut cc, Flow::Cleaner, idle));
        advance(ms(2)).await;
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 1)));
        // Only records being applied lift a full limit, while a rest that ended since the cleaner
        // was checked wakes it right away.
        assert_eq!(cc.next_wakeup(&inflight(0, 0, 1), 1), None);
        assert!(
            cc.next_wakeup(&idle, 0)
                .is_some_and(|at| at <= Instant::now())
        );
        assert!(admits(&mut cc, Flow::Cleaner, idle));

        // The load fades once the other flows stop, and the cleaner gets its most share of 50%.
        advance(ms(10_000)).await;
        cc.on_apply_batch(&applied(&cc, &[(Flow::Cleaner, ms(10))]));
        advance(ms(9)).await;
        assert!(!admits(&mut cc, Flow::Cleaner, idle));
        advance(ms(1)).await;
        assert!(admits(&mut cc, Flow::Cleaner, inflight(0, 0, 1)));
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 2)));

        // Cheap purges of 0.2 ms each raise the limit to the background share of 35 records, and
        // to 25 under full load.
        let cheap = applied(&cc, &[(Flow::Cleaner, Duration::from_micros(200)); 32]);
        for _ in 0..60 {
            cc.on_apply_batch(&cheap);
            advance(ms(10)).await;
        }
        assert!(admits(&mut cc, Flow::Cleaner, inflight(0, 0, 34)));
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 35)));
        cc.on_apply_batch(&applied(&cc, &[(Flow::Invoker, ms(1000))]));
        assert!(admits(&mut cc, Flow::Cleaner, inflight(0, 0, 24)));
        assert!(!admits(&mut cc, Flow::Cleaner, inflight(0, 0, 25)));
    }

    #[test]
    fn apply_feedback_attribution() {
        let cc = congestion_control();
        let assert_took = |applied: AppliedRecords, records, duration| {
            assert_eq!(applied.records, records);
            assert!(applied.duration.abs_diff(duration) < Duration::from_micros(1));
        };

        // The commit is charged in proportion to the time the commands took to apply...
        let mut feedback = applied(
            &cc,
            &[
                (Flow::Cleaner, ms(4)),
                (Flow::Cleaner, ms(2)),
                (Flow::Invoker, ms(2)),
            ],
        );
        feedback.on_applied(None, Duration::ZERO);
        feedback.on_committed(ms(4));
        assert_took(feedback.background, 2, ms(9));
        assert_took(feedback.foreground, 2, ms(3));

        // ...or to their number if they took no time.
        let mut feedback = applied(&cc, &[(Flow::Cleaner, Duration::ZERO)]);
        feedback.on_applied(None, Duration::ZERO);
        feedback.on_committed(ms(2));
        assert_took(feedback.background, 1, ms(1));
        assert_took(feedback.foreground, 1, ms(1));

        // Without a background flow, nothing is paced, and there's no feedback to fill in.
        let opts = SelfProposerCongestionControl {
            background_flows: Vec::new(),
            ..Default::default()
        };
        let cc = CongestionControl::new(&opts, PartitionId::new_unchecked(1)).expect("enabled");
        assert!(cc.apply_feedback().is_none());

        // Purges are the cleaner's as the state machine finds them, other self-proposed commands
        // are the network service's unless their kind has a flow, and the rest are no flow's.
        assert_eq!(
            proposing_flow(CommandKind::PurgeInvocation, true, true),
            Some(Flow::Cleaner)
        );
        assert_eq!(
            proposing_flow(CommandKind::PurgeJournal, true, false),
            Some(Flow::NetworkService)
        );
        assert_eq!(
            proposing_flow(CommandKind::TruncateOutbox, true, false),
            Some(Flow::Shuffle)
        );
        assert_eq!(proposing_flow(CommandKind::Invoke, false, false), None);
    }
}
