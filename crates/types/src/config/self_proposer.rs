// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

/// # Self-proposer congestion control
///
/// Limits the records a partition leader keeps in flight, i.e. proposed to its own log but not
/// yet applied. The limit is shared by three classes of flows:
/// - Latency flows may use the whole limit, and `latency-share` of it is kept free for them.
/// - Regular flows, the ones in neither list, and background flows together may use what the
///   latency share leaves.
/// - Background flows may use up to `background-share` of the limit, and are further paced by
///   their apply time and partition load.
///
/// A flow is checked before it proposes, so a single batch may exceed these by up to its size.
///
/// ```toml
/// [worker.self-proposer-congestion-control]
/// mode = "static"
/// limit = 500
/// latency-share = 0.2
/// background-share = 0.07
/// latency-flows = ["network-service"]
/// background-flows = ["cleaner"]
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "kebab-case",
    try_from = "SelfProposerCongestionControlShadow"
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub struct SelfProposerCongestionControl {
    #[serde(flatten)]
    pub mode: SelfProposerCongestionControlMode,
    /// The fraction of the limit kept free for the latency flows.
    pub latency_share: f64,
    /// The largest fraction of the limit the background flows may use.
    pub background_share: f64,
    pub latency_flows: Vec<SelfProposerFlow>,
    pub background_flows: Vec<SelfProposerFlow>,
}

impl Default for SelfProposerCongestionControl {
    fn default() -> Self {
        Self {
            mode: SelfProposerCongestionControlMode::default(),
            latency_share: 0.2,
            background_share: 0.07,
            latency_flows: vec![SelfProposerFlow::NetworkService],
            background_flows: vec![SelfProposerFlow::Cleaner],
        }
    }
}

impl SelfProposerCongestionControl {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

// What a configuration file holds. Its options are documented here, since the schema is generated
// from it.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(rename = "SelfProposerCongestionControl")
)]
struct SelfProposerCongestionControlShadow {
    // Spelled out instead of flattening the mode, so that a section without `mode` keeps the
    // default one.
    /// # Mode
    ///
    /// How the limit is set.
    ///
    /// Default: `static`
    ///
    /// Since v1.8.2
    #[serde(default)]
    mode: ModeKind,
    /// # Limit
    ///
    /// The records a partition leader keeps in flight at most, in the `static` mode.
    ///
    /// Default: 500
    ///
    /// Since v1.8.2
    #[serde(default = "default_static_limit")]
    limit: NonZeroUsize,
    /// # Latency share
    ///
    /// The fraction of the limit kept free for the latency flows: the other flows may only use
    /// what it leaves. Ignored when there are no latency flows.
    ///
    /// Default: 0.2
    ///
    /// Since v1.8.2
    #[serde(default = "default_latency_share")]
    latency_share: f64,
    /// # Background share
    ///
    /// The largest fraction of the limit the background flows may use.
    ///
    /// Default: 0.07
    ///
    /// Since v1.8.2
    #[serde(default = "default_background_share")]
    background_share: f64,
    /// # Latency flows
    ///
    /// Flows that are latency sensitive: they may use the whole limit, and a share of it is kept
    /// free for them.
    ///
    /// Default: `["network-service"]`
    ///
    /// Since v1.8.2
    #[serde(default = "default_latency_flows")]
    latency_flows: Vec<SelfProposerFlow>,
    /// # Background flows
    ///
    /// Flows whose work can be deferred. They are capped at `background-share` of the limit and
    /// automatically paced based on how long their commands take to apply and how busy the
    /// partition is.
    ///
    /// Default: `["cleaner"]`
    ///
    /// Since v1.8.2
    #[serde(default = "default_background_flows")]
    background_flows: Vec<SelfProposerFlow>,
}

/// How the limit on records in flight is set.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(rename = "SelfProposerCongestionControlMode")
)]
enum ModeKind {
    /// No limit on the records in flight.
    Disabled,
    /// A fixed limit on the records in flight, set by `limit`.
    #[default]
    Static,
}

fn default_static_limit() -> NonZeroUsize {
    DEFAULT_STATIC_LIMIT
}

fn default_latency_share() -> f64 {
    SelfProposerCongestionControl::default().latency_share
}

fn default_background_share() -> f64 {
    SelfProposerCongestionControl::default().background_share
}

fn default_latency_flows() -> Vec<SelfProposerFlow> {
    SelfProposerCongestionControl::default().latency_flows
}

fn default_background_flows() -> Vec<SelfProposerFlow> {
    SelfProposerCongestionControl::default().background_flows
}

impl TryFrom<SelfProposerCongestionControlShadow> for SelfProposerCongestionControl {
    type Error = String;

    fn try_from(shadow: SelfProposerCongestionControlShadow) -> Result<Self, Self::Error> {
        let SelfProposerCongestionControlShadow {
            mode,
            limit,
            latency_share,
            background_share,
            latency_flows,
            background_flows,
        } = shadow;
        let mode = match mode {
            ModeKind::Disabled => SelfProposerCongestionControlMode::Disabled,
            ModeKind::Static => SelfProposerCongestionControlMode::Static { limit },
        };
        if !(0.0..1.0).contains(&latency_share) {
            return Err(format!(
                "latency-share ({latency_share}) must be at least 0 and less than 1"
            ));
        }
        if !(0.0..=1.0).contains(&background_share) {
            return Err(format!(
                "background-share ({background_share}) must be between 0 and 1"
            ));
        }
        if let Some(flow) = latency_flows
            .iter()
            .find(|flow| background_flows.contains(flow))
        {
            return Err(format!(
                "flow '{flow}' is in both latency-flows and background-flows"
            ));
        }
        Ok(Self {
            mode,
            latency_share,
            background_share,
            latency_flows,
            background_flows,
        })
    }
}

const DEFAULT_STATIC_LIMIT: NonZeroUsize = NonZeroUsize::new(500).unwrap();

/// How the self-proposer congestion control limits the records in flight.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(tag = "mode", rename_all = "kebab-case")]
pub enum SelfProposerCongestionControlMode {
    /// No limit on the number of in-flight records.
    Disabled,
    /// A fixed limit on the number of in-flight records.
    #[serde(rename_all = "kebab-case")]
    Static { limit: NonZeroUsize },
}

impl Default for SelfProposerCongestionControlMode {
    fn default() -> Self {
        Self::Static {
            limit: DEFAULT_STATIC_LIMIT,
        }
    }
}

/// A source of the records a partition leader proposes to its own log.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    enum_map::Enum,
    strum::Display,
    strum::IntoStaticStr,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum SelfProposerFlow {
    /// Progress reported by running invocations, such as journal entries and results.
    Invoker,
    /// Timers that fire, such as sleeps.
    Timer,
    /// Truncations of the outbox, once its messages were delivered to other partitions.
    Shuffle,
    /// Purges of completed invocations and journals whose retention expired.
    Cleaner,
    /// Updates of the registered services and deployments.
    UpsertSchema,
    /// Updates of the rules that limit invocations.
    UpsertRuleBook,
    /// Requests sent to the partition, such as new invocations from ingress, Admin API
    /// operations and messages from other partitions.
    NetworkService,
    /// Updates of the point up to which the partition's log can be trimmed.
    PartitionMaintenance,
    /// Decisions of the invocation scheduler to start or yield queued invocations.
    Scheduler,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::WorkerOptions;

    #[test]
    fn self_proposer_congestion_control_config() {
        // A static limit of 500 by default, omitted when serialized.
        let options = WorkerOptions::default();
        assert_eq!(
            options.self_proposer_congestion_control.mode,
            SelfProposerCongestionControlMode::Static {
                limit: NonZeroUsize::new(500).unwrap()
            }
        );
        let defaults = serde_json::to_value(options).unwrap();
        assert!(defaults.get("self-proposer-congestion-control").is_none());

        let parse = |cc: serde_json::Value| {
            let mut value = defaults.clone();
            value["self-proposer-congestion-control"] = cc;
            serde_json::from_value::<WorkerOptions>(value)
                .map(|options| options.self_proposer_congestion_control)
        };

        // Unset options keep their defaults, including the mode.
        let cc = parse(serde_json::json!({"limit": 1000})).unwrap();
        assert_eq!(
            cc.mode,
            SelfProposerCongestionControlMode::Static {
                limit: NonZeroUsize::new(1000).unwrap()
            }
        );
        assert_eq!(cc.latency_flows, vec![SelfProposerFlow::NetworkService]);
        assert_eq!(cc.background_flows, vec![SelfProposerFlow::Cleaner]);
        assert!(
            parse(serde_json::json!({"background-share": 0.07}))
                .unwrap()
                .is_default()
        );
        let cc = parse(serde_json::json!({"mode": "disabled"})).unwrap();
        assert_eq!(cc.mode, SelfProposerCongestionControlMode::Disabled);
        assert_eq!(parse(serde_json::to_value(&cc).unwrap()).unwrap(), cc);

        // Custom classes survive a round trip.
        let cc = parse(serde_json::json!({
            "mode": "static",
            "limit": 500,
            "latency-share": 0.3,
            "latency-flows": ["network-service", "invoker"],
            "background-flows": [],
        }))
        .unwrap();
        assert_eq!(cc.latency_share, 0.3);
        assert_eq!(cc.background_share, 0.07);
        assert_eq!(
            cc.latency_flows,
            vec![SelfProposerFlow::NetworkService, SelfProposerFlow::Invoker]
        );
        assert!(cc.background_flows.is_empty());
        assert_eq!(parse(serde_json::to_value(&cc).unwrap()).unwrap(), cc);

        // A flow can't be in two classes, and the latency share must leave room for the rest.
        assert!(
            parse(serde_json::json!({"mode": "disabled", "latency-flows": ["cleaner"]})).is_err()
        );
        assert!(parse(serde_json::json!({"mode": "disabled", "latency-share": 1.0})).is_err());
    }
}
