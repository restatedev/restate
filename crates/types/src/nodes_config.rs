// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::num::NonZero;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::Context;
use enumset::{EnumSet, EnumSetType};
use restate_clock::{UniqueTimestamp, WallClock};
use serde_with::serde_as;

use crate::base62_util::base62_max_length_for_type;
use crate::locality::NodeLocation;
use crate::metadata::GlobalMetadata;
use crate::net::address::{AdvertisedAddress, ControlPort, FabricPort, ListenerPort};
use crate::net::metadata::{MetadataContainer, MetadataKind};
use crate::net::selection::{select, select_entry};
use crate::{
    GenerationalNodeId, NodeId, PlainNodeId, RestateVersion, SemanticRestateVersion, base62_util,
    flexbuffers_storage_encode_decode,
};
use crate::{Version, Versioned};
use ahash::HashMap;

#[derive(
    Clone,
    Copy,
    derive_more::Debug,
    derive_more::From,
    Eq,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(transparent)]
#[debug("ClusterFingerprint({_0})")]
pub struct ClusterFingerprint(NonZero<u64>);

#[derive(Debug, thiserror::Error)]
#[error("invalid fingerprint value: {0}")]
pub struct InvalidFingerprint(u64);

impl TryFrom<u64> for ClusterFingerprint {
    type Error = InvalidFingerprint;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Ok(Self(NonZero::new(value).ok_or(InvalidFingerprint(value))?))
    }
}

impl ClusterFingerprint {
    pub fn generate() -> Self {
        Self(rand::random())
    }

    pub fn to_u64(self) -> u64 {
        self.0.get()
    }
}

impl std::fmt::Display for ClusterFingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut buf = [b'0'; base62_max_length_for_type::<u64>()];
        let written = base62_util::base62_encode_fixed_width_u64(self.0.get(), &mut buf);
        // SAFETY; the array was initialised with valid utf8 and base_encode_fixed_width_u64 only writes utf8
        f.write_str(unsafe { std::str::from_utf8_unchecked(&buf[0..written]) })
    }
}

impl FromStr for ClusterFingerprint {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let size_to_read = base62_max_length_for_type::<u64>();
        if s.len() < size_to_read {
            return Err(anyhow::anyhow!(
                "invalid cluster fingerprint: too short (expected at least {} chars, got {})",
                size_to_read,
                s.len()
            ));
        }

        let decoded =
            base62::decode_alternative(s.trim_start_matches('0')).or_else(|e| match e {
                // If we trim all zeros and nothing left, we assume there was a
                // single zero value in the original input.
                base62::DecodeError::EmptyInput => Ok(0),
                _ => Err(anyhow::anyhow!("malformed cluster fingerprint: {e}")),
            })?;
        let out = u64::from_be(
            decoded
                .try_into()
                .context("malformed cluster fingerprint")?,
        );

        Ok(Self(NonZero::new(out).ok_or_else(|| {
            anyhow::anyhow!("cluster fingerprint must be a non-zero value")
        })?))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NodesConfigError {
    #[error("node {0} was not found in config")]
    UnknownNodeId(NodeId),
    #[error("node {0} has been permanently deleted from config")]
    Deleted(NodeId),
    #[error("node was found but has a mismatching generation (expected={expected} found={found})")]
    GenerationMismatch { expected: NodeId, found: NodeId },
}

// PartialEq+Eq+Clone+Copy are implemented by EnumSetType
// Note that the order of the variants matter, the variants are ordered by the order
// we'd bind their respective ports/sockets on startup.
#[derive(
    Debug, Hash, EnumSetType, Ord, PartialOrd, strum::Display, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[enumset(serialize_repr = "list")]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
#[cfg_attr(feature = "clap", clap(rename_all = "kebab-case"))]
pub enum Role {
    /// Serves HTTP ingress requests
    HttpIngress,
    /// Admin runs cluster controller and user-facing admin APIs
    Admin,
    /// A worker runs partition processor (journal, state, and drives invocations)
    Worker,
    /// Serves a log-server for replicated loglets
    LogServer,
    /// Serves the metadata store
    // For backwards-compatibility also accept the old name
    #[serde(alias = "metadata-store")]
    #[serde(rename(serialize = "metadata-server"))]
    MetadataServer,
}

#[derive(
    Debug,
    Hash,
    EnumSetType,
    Ord,
    PartialOrd,
    strum::Display,
    strum::EnumString,
    strum::VariantNames,
    serde::Serialize,
    serde::Deserialize,
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[enumset(serialize_repr = "list")]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
#[cfg_attr(feature = "clap", clap(rename_all = "kebab-case"))]
pub enum ClusterFeature {
    #[cfg_attr(feature = "clap", clap(skip))]
    Unknown,
    /// Confines idempotent invocations on unscoped services to a bounded, per-service
    /// set of partition-key buckets instead of hashing the idempotency key over the
    /// full partition-key space.
    ///
    /// When disabled, the partition key for an idempotent invocation is derived by
    /// hashing the idempotency key directly, spreading invocations across all
    /// partitions. When enabled, each unscoped service is assigned a deterministic
    /// set of partition-key buckets, and an idempotent invocation is routed to
    /// one bucket selected by its idempotency key — colocating a service's
    /// idempotent traffic on a small, predictable subset of partitions.
    ///
    /// This is a one-way, cluster-wide decision: once idempotent invocations have
    /// been accepted under a given sharding scheme, switching schemes would
    /// re-shard them onto different partitions and break deduplication. For that
    /// reason this flag is persisted in [`NodesConfiguration`] at provisioning
    /// time and cannot be toggled afterward.
    #[cfg_attr(feature = "clap", clap(skip))]
    ControlledIdempotentSharding,
    /// Spaces the partition-key buckets of each unscoped service evenly over the
    /// partition-key space instead of hashing every bucket independently.
    ///
    /// Each unscoped service owns a fixed set of partition-key buckets, used for idempotent
    /// invocations under [`ClusterFeature::ControlledIdempotentSharding`] and for the
    /// ingestion API. (All other non-idempotent invocations always use evenly spaced buckets, since
    /// nothing depends on which partition they land on.) When disabled, every bucket is hashed to an
    /// independent partition key, which leaves some partitions with noticeably more buckets
    /// than others. When enabled, the buckets are evenly spaced, so every partition of an
    /// equally sized partition table owns the same number of buckets (+/- 1).
    ///
    /// Like [`ClusterFeature::ControlledIdempotentSharding`], this is a one-way, cluster-wide
    /// decision fixed at provisioning time: switching would re-shard idempotent invocations
    /// onto different partitions and break deduplication.
    ///
    /// Not part of [`ClusterFeature::default_features`] yet: it is only enabled when the
    /// provisioning node sets `experimental-enable-evenly-spaced-service-buckets`.
    #[cfg_attr(feature = "clap", clap(skip))]
    EvenlySpacedServiceBuckets,
}

impl ClusterFeature {
    pub fn default_features() -> EnumSet<Self> {
        enumset::enum_set!(Self::ControlledIdempotentSharding)
    }

    /// The names of all features, as they are displayed and parsed.
    pub fn names() -> impl Iterator<Item = &'static str> {
        <Self as strum::VariantNames>::VARIANTS
            .iter()
            .copied()
            .filter(|name| *name != "unknown")
    }
}

#[serde_as]
#[derive(derive_more::Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct NodesConfiguration {
    version: Version,
    cluster_name: String,
    // A unique fingerprint for this cluster. Introduced in v1.3 for forward compatibility. As of
    // v1.6, we expect this cluster fingerprint to be present. Will be used to uniquely identify
    // this cluster instance. The value is None if the nodes configuration is invalid.
    //
    // NOTE: This is optional due to the issue described in https://github.com/restatedev/restate/issues/4293
    cluster_fingerprint: Option<ClusterFingerprint>,
    // flexbuffers only supports string-keyed maps :-( --> so we store it as vector of kv pairs
    #[serde_as(as = "serde_with::Seq<(_, _)>")]
    nodes: HashMap<PlainNodeId, MaybeNode>,
    #[debug(skip)]
    name_lookup: HashMap<String, PlainNodeId>,
    // The last modification time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    modified_at: Option<UniqueTimestamp>,
    // A set of enabled cluster wide features.
    // Those features can be only enabled during cluster provisioning
    #[serde(default)]
    features: EnumSet<ClusterFeature>,
}

impl Default for NodesConfiguration {
    fn default() -> Self {
        Self {
            version: Version::INVALID,
            cluster_fingerprint: None,
            cluster_name: "Unspecified".to_owned(),
            nodes: Default::default(),
            name_lookup: Default::default(),
            modified_at: None,
            features: EnumSet::empty(),
        }
    }
}

impl GlobalMetadata for NodesConfiguration {
    const KEY: &'static str = "nodes_config";

    const KIND: MetadataKind = MetadataKind::NodesConfiguration;

    fn into_container(self: Arc<Self>) -> MetadataContainer {
        MetadataContainer::NodesConfiguration(self)
    }

    fn validate_update(&self, previous: Option<&Arc<Self>>) -> Result<(), anyhow::Error> {
        // never accept new configuration that changes the cluster fingerprint
        if let Some(current_config) = previous
            && let Some(current_fingerprint) = current_config.cluster_fingerprint()
            && self
                .cluster_fingerprint()
                .is_none_or(|incoming| incoming != current_fingerprint)
        {
            Err(anyhow::anyhow!(
                "Cannot accept nodes-configuration update that mutates the cluster fingerprint. Rejected a change of fingerprint from '{}' to incoming value of '{}'.",
                current_fingerprint,
                self.cluster_fingerprint()
                    .map(|f| f.to_string())
                    .unwrap_or_default()
            ))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, strum::EnumIs, serde::Serialize, serde::Deserialize)]
enum MaybeNode {
    Tombstone,
    Node(Box<NodeConfig>),
}

/// First release whose metadata servers keep address lists in membership writes. Every release
/// from 1.9.0 on carries the logic in [`NodesConfiguration::all_metadata_servers_keep_address_lists`],
/// so this must not be lowered to a release that might not, such as a 1.8.x patch built from a
/// hotfix branch. If that logic first ships later than 1.9.0, raise this to that release.
/// Pre-release builds of it, such as `1.9.0-dev`, count: they are built from a main that carries
/// the logic, so development clusters switch on with the version bump.
pub const ADDRESS_LISTS_IN_MEMBERSHIP_WRITES: SemanticRestateVersion =
    SemanticRestateVersion::new(1, 9, 0);

/// An advertised address for callers whose own location starts with `location`. An entry without
/// a location is for every caller.
#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct QualifiedAddress<P: ListenerPort> {
    pub address: AdvertisedAddress<P>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<NodeLocation>,
}

/// Logs an address list entry that this version cannot read. Such entries are skipped instead of
/// failing the decode of the whole configuration, because a newer version may publish entries
/// that this one rejects, for example a location with more scopes.
struct SkippedAddressEntry;

impl serde_with::InspectError for SkippedAddressEntry {
    fn inspect_error(error: impl serde::de::Error) {
        tracing::debug!(%error, "Skipping an advertised address entry this version cannot read");
    }
}

#[serde_as]
#[derive(
    Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize, typed_builder::TypedBuilder,
)]
pub struct NodeConfig {
    pub name: String,
    pub current_generation: GenerationalNodeId,
    pub address: AdvertisedAddress<FabricPort>,
    /// Fabric addresses for callers in specific locations, in this node's order of preference.
    /// Empty means `address` is the only route. Versions that predate this field drop it when
    /// they rewrite the configuration, and entries this version cannot read are skipped.
    /// Introduced in v1.8.2; a node publishes its configured `advertised-addresses` here when
    /// it joins.
    #[serde_as(as = "serde_with::VecSkipError<_, SkippedAddressEntry>")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[builder(default)]
    pub addresses: Vec<QualifiedAddress<FabricPort>>,
    /// The address to use for control plane requests (NodeCtlSvc / ClusterCtrlSvc)
    /// Introduced in v1.6.0 (for forward compatibility, not populated by v1.6.0)
    /// Since v1.8.2, nodes populate this on startup, defaulting to the fabric address. A value
    /// this version cannot read decodes as absent, so `ctrl_address()` falls back to `address`,
    /// instead of failing the decode of the whole configuration.
    #[serde_as(as = "serde_with::DefaultOnError")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    pub ctrl_address: Option<AdvertisedAddress<ControlPort>>,
    /// Control addresses for callers in specific locations, in this node's order of preference.
    /// Empty means `ctrl_address()` is the only route. Entries this version cannot read are
    /// skipped.
    /// Introduced in v1.8.2; a node publishes its configured
    /// `ctrl-advertised-addresses` here when it joins, or its fabric list when it has
    /// no control list.
    #[serde_as(as = "serde_with::VecSkipError<_, SkippedAddressEntry>")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[builder(default)]
    pub ctrl_addresses: Vec<QualifiedAddress<ControlPort>>,
    pub roles: EnumSet<Role>,
    #[serde(default)]
    #[builder(default)]
    pub log_server_config: LogServerConfig,
    #[serde(default)]
    #[builder(default)]
    pub location: NodeLocation,
    #[serde(default)]
    #[builder(default)]
    pub metadata_server_config: MetadataServerConfig,
    #[serde(default)]
    #[builder(default)]
    pub worker_config: WorkerConfig,
    /// The binary version observed from this node generation
    /// Introduced in v1.6.0
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[builder(setter(strip_option))]
    pub binary_version: Option<RestateVersion>,
}

impl NodeConfig {
    #[inline]
    pub fn has_role(&self, role: Role) -> bool {
        self.roles.contains(role)
    }

    pub fn ctrl_address(&self) -> Cow<'_, AdvertisedAddress<ControlPort>> {
        match &self.ctrl_address {
            Some(addr) => Cow::Borrowed(addr),
            None => Cow::Owned(self.address.clone().coerce()),
        }
    }

    /// The fabric address a caller at `caller` dials: the first entry of `addresses` that is
    /// `usable` at the closest scope of the caller's location, else `address`. See
    /// [`crate::net::selection`].
    pub fn address_for(
        &self,
        caller: &NodeLocation,
        usable: impl Fn(&AdvertisedAddress<FabricPort>) -> bool,
    ) -> &AdvertisedAddress<FabricPort> {
        select(caller, &self.address, &self.addresses, usable)
    }

    /// The control address a caller at `caller` dials: the first entry of `ctrl_addresses` that is
    /// `usable` at the closest scope of the caller's location, else [`Self::ctrl_address`]. See
    /// [`crate::net::selection`].
    pub fn ctrl_address_for(
        &self,
        caller: &NodeLocation,
        usable: impl Fn(&AdvertisedAddress<ControlPort>) -> bool,
    ) -> Cow<'_, AdvertisedAddress<ControlPort>> {
        select_entry(caller, &self.ctrl_addresses, usable)
            .map(Cow::Borrowed)
            .unwrap_or_else(|| self.ctrl_address())
    }
}

impl NodesConfiguration {
    pub fn new(version: Version, cluster_name: String, fingerprint: ClusterFingerprint) -> Self {
        Self {
            version,
            cluster_fingerprint: Some(fingerprint),
            cluster_name,
            nodes: HashMap::default(),
            name_lookup: HashMap::default(),
            modified_at: Some(UniqueTimestamp::from_unix_millis_unchecked(
                WallClock::now_ms(),
            )),
            features: EnumSet::empty(),
        }
    }

    #[cfg(feature = "test-util")]
    pub fn new_for_testing() -> Self {
        Self {
            version: Version::MIN,
            cluster_fingerprint: Some(ClusterFingerprint::generate()),
            cluster_name: String::from("test-cluster"),
            nodes: HashMap::default(),
            name_lookup: HashMap::default(),
            modified_at: Some(UniqueTimestamp::from_unix_millis_unchecked(
                WallClock::now_ms(),
            )),
            features: EnumSet::empty(),
        }
    }

    pub fn len(&self) -> usize {
        self.name_lookup.len()
    }

    pub fn contains(&self, id: &PlainNodeId) -> bool {
        self.nodes
            .get(id)
            .map(|maybe| maybe.is_node())
            .unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.name_lookup.is_empty()
    }

    pub fn cluster_fingerprint(&self) -> Option<ClusterFingerprint> {
        self.cluster_fingerprint
    }

    pub fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    pub fn features(&self) -> EnumSet<ClusterFeature> {
        self.features
    }

    pub fn set_features(&mut self, features: EnumSet<ClusterFeature>) {
        self.features |= features;
    }

    pub fn increment_version(&mut self) {
        self.version += Version::from(1);
        self.modified_at = Some(UniqueTimestamp::from_unix_millis_unchecked(
            WallClock::now_ms(),
        ));
    }

    #[cfg(feature = "test-util")]
    pub fn set_version(&mut self, version: Version) {
        self.version = version;
    }

    /// Removes the node with the given `id` by inserting a tombstone for it.
    ///
    /// # Important
    /// You should only remove nodes from the nodes configuration once they are fully drained. This
    /// means they shouldn't be part of any node set, be a member of the latest metadata cluster
    /// configuration, or run any partition processors. It is your responsibility to ensure this
    /// condition before removing a node!
    pub fn remove_node_unchecked(&mut self, id: impl Into<PlainNodeId>) {
        let node_id = id.into();
        // only keep tombstones for known nodes
        if let Some(node_config) = self.nodes.get_mut(&node_id) {
            if let MaybeNode::Node(node_config) = node_config {
                self.name_lookup.remove(&node_config.name);
            }
            *node_config = MaybeNode::Tombstone;
        }
    }

    /// Insert or replace a node with a config.
    pub fn upsert_node(&mut self, node: NodeConfig) {
        debug_assert!(!node.name.is_empty());

        let plain_id = node.current_generation.as_plain();
        let name = node.name.clone();
        let existing = self.nodes.insert(plain_id, MaybeNode::Node(Box::new(node)));
        if let Some(MaybeNode::Node(existing)) = existing {
            self.name_lookup.remove(&existing.name);
        }

        self.name_lookup.insert(name, plain_id);
    }

    /// Current version of the config
    pub fn version(&self) -> Version {
        self.version
    }

    /// Find a node by its ID. If called with a generational ID, the node config will only return
    /// if the node has the same generation, otherwise, it returns
    /// NodeConfigError::GenerationMismatch. If called with a plain node id (either PlainNodeId, or
    /// NodeId::Plain) then it won't care about the generation and will only return based on the ID
    /// match.
    pub fn find_node_by_id(&self, id: impl Into<NodeId>) -> Result<&NodeConfig, NodesConfigError> {
        let node_id: NodeId = id.into();
        let maybe = self.nodes.get(&node_id.id());
        let Some(maybe) = maybe else {
            return Err(NodesConfigError::UnknownNodeId(node_id));
        };

        let found = match maybe {
            MaybeNode::Tombstone => return Err(NodesConfigError::Deleted(node_id)),
            MaybeNode::Node(found) => found,
        };

        if node_id
            .as_generational()
            .is_some_and(|requested_generational| {
                requested_generational != found.current_generation
            })
        {
            return Err(NodesConfigError::GenerationMismatch {
                expected: node_id,
                found: found.current_generation.into(),
            });
        }

        Ok(found)
    }

    /// Find a node config by its name.
    pub fn find_node_by_name(&self, name: impl AsRef<str>) -> Option<&NodeConfig> {
        let id = self.name_lookup.get(name.as_ref())?;
        self.find_node_by_id(*id).ok()
    }

    /// Returns [`StorageState::Disabled`] if a node is deleted or unrecognized
    pub fn get_log_server_storage_state(&self, node_id: &PlainNodeId) -> StorageState {
        let maybe = self.nodes.get(node_id);
        let Some(maybe) = maybe else {
            return StorageState::Provisioning;
        };
        match maybe {
            MaybeNode::Tombstone => StorageState::Disabled,
            MaybeNode::Node(found) => found.log_server_config.storage_state,
        }
    }

    pub fn get_metadata_server_state(&self, node_id: &PlainNodeId) -> MetadataServerState {
        let maybe = self.nodes.get(node_id);
        let Some(maybe) = maybe else {
            return MetadataServerState::Standby;
        };
        match maybe {
            MaybeNode::Tombstone => MetadataServerState::Standby,
            MaybeNode::Node(found) => {
                if found.roles.contains(Role::MetadataServer) {
                    found.metadata_server_config.metadata_server_state
                } else {
                    MetadataServerState::Standby
                }
            }
        }
    }

    /// Returns [`WorkerState::Disabled`] if a node is deleted or [`WorkerState::Provisioning`]
    /// if the node is not a worker or has not started yet.
    pub fn get_worker_state(&self, node_id: &PlainNodeId) -> WorkerState {
        let maybe = self.nodes.get(node_id);
        let Some(maybe) = maybe else {
            return WorkerState::Provisioning;
        };
        match maybe {
            MaybeNode::Tombstone => WorkerState::Disabled,
            MaybeNode::Node(found) => found.worker_config.worker_state,
        }
    }

    pub fn get_admin_nodes(&self) -> impl Iterator<Item = &NodeConfig> {
        self.nodes.values().filter_map(|maybe| match maybe {
            MaybeNode::Node(node) if node.roles.contains(Role::Admin) => Some(node.as_ref()),
            _ => None,
        })
    }

    pub fn has_worker_role(&self, node_id: &PlainNodeId) -> bool {
        self.nodes.get(node_id).is_some_and(|maybe| match maybe {
            MaybeNode::Node(node) => node.has_role(Role::Worker),
            _ => false,
        })
    }

    /// Iterate over nodes with a given role
    pub fn iter_role(&self, role: Role) -> impl Iterator<Item = (PlainNodeId, &'_ NodeConfig)> {
        self.nodes.iter().filter_map(move |(k, v)| match v {
            MaybeNode::Node(node) if node.has_role(role) => Some((*k, node.as_ref())),
            _ => None,
        })
    }

    /// Iterate over all non-tombstone nodes
    pub fn iter(&self) -> impl Iterator<Item = (PlainNodeId, &'_ NodeConfig)> {
        self.nodes.iter().filter_map(|(k, v)| {
            if let MaybeNode::Node(node) = v {
                Some((*k, node.as_ref()))
            } else {
                None
            }
        })
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = (PlainNodeId, &'_ mut NodeConfig)> {
        self.nodes.iter_mut().filter_map(|(k, v)| {
            if let MaybeNode::Node(node) = v {
                Some((*k, node.as_mut()))
            } else {
                None
            }
        })
    }

    /// Whether every metadata server keeps the address lists when it rewrites this configuration
    /// for a membership change, judged by the binary versions the metadata servers recorded here.
    ///
    /// Each metadata server applies a membership change by re-encoding its own decoded copy, so
    /// all of them must agree on whether the lists survive. Versions before
    /// [`ADDRESS_LISTS_IN_MEMBERSHIP_WRITES`] drop them, either because they do not know the
    /// lists or because they clear them for this reason. The decision therefore depends only on
    /// this replicated configuration, which every metadata server sees identically, and never on
    /// the version of the binary evaluating it.
    ///
    /// Versions at or above it still drop entries they cannot decode, so an entry or
    /// `ctrl_address` shape introduced later must stay readable by every metadata server version
    /// that can run alongside it, or needs a replicated gate of its own. Raising the constant
    /// cannot help with that, because deployed binaries keep theirs.
    pub fn all_metadata_servers_keep_address_lists(&self) -> bool {
        self.iter_role(Role::MetadataServer).all(|(_, node)| {
            node.binary_version
                .as_ref()
                .and_then(|version| SemanticRestateVersion::try_from(version).ok())
                .is_some_and(|version| {
                    version.release_is_equal_or_newer_than(&ADDRESS_LISTS_IN_MEMBERSHIP_WRITES)
                })
        })
    }

    /// Whether every worker that may run partitions, that is every one that isn't disabled, last
    /// started with `version` or a newer release, or a pre-release of either. Workers record their
    /// version each time they start; one that hasn't recorded it counts as older.
    pub fn all_workers_run_at_least(&self, version: &SemanticRestateVersion) -> bool {
        self.workers_run_at_least(version, false)
    }

    /// Like [`Self::all_workers_run_at_least`], but disabled workers count too: a partition's
    /// current replica set may still consist of disabled workers until it's reconfigured, so
    /// whatever reads partition data must assume they serve it.
    pub fn all_workers_including_disabled_run_at_least(
        &self,
        version: &SemanticRestateVersion,
    ) -> bool {
        self.workers_run_at_least(version, true)
    }

    fn workers_run_at_least(&self, version: &SemanticRestateVersion, disabled: bool) -> bool {
        self.iter_role(Role::Worker)
            .filter(|(_, node)| disabled || !node.worker_config.worker_state.is_disabled())
            .all(|(_, node)| {
                node.binary_version
                    .as_ref()
                    .and_then(|binary| SemanticRestateVersion::try_from(binary).ok())
                    .is_some_and(|binary| binary.release_is_equal_or_newer_than(version))
            })
    }

    /// Removes the fabric and control address lists from every node.
    pub fn clear_address_lists(&mut self) {
        for (_, node) in self.iter_mut() {
            node.addresses.clear();
            node.ctrl_addresses.clear();
        }
    }

    /// Returns the maximum known plain node id.
    pub fn max_plain_node_id(&self) -> Option<PlainNodeId> {
        self.nodes.keys().max().cloned()
    }

    pub fn is_valid(&self) -> bool {
        self.version != Version::INVALID
    }
}

impl Versioned for NodesConfiguration {
    fn version(&self) -> Version {
        self.version()
    }
}

#[derive(
    Clone,
    Debug,
    Copy,
    Default,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    derive_more::IsVariant,
    serde::Serialize,
    serde::Deserialize,
    strum::Display,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
pub enum StorageState {
    // [authoritative]
    /// The node is not expected to be a member of any write set. The node will self-provision its
    /// log-store to `ReadWrite` once it's written its own storage marker to disk.
    ///
    /// A node can never transition back to `Provisioning` once it has transitioned out of it.
    ///
    /// For all intents and purposes, this is equivalent to a `ReadOnly` state, except that it's
    /// excluded from nodeset generation. The difference between this and `ReadOnly` is that, if a
    /// node is in Provisioning state, we are confident that it has not been added to node sets, and
    /// we can safely remove it from the cluster without checking the log-chain or trim points of
    /// loglets. Note that if this node happens to be in a nodeset (although control plane shouldn't
    /// add it), spread selectors will not write any data to it until they observe a state
    /// transition to `ReadWrite`. This behaviour matches the `ReadOnly` state.
    ///
    /// - can read from: **yes** (likely to not have data, but it might if it transitioned into `ReadWrite`)
    /// - can write to: **yes** but excluded from new node sets; if you see it in a nodeset, try writing to it
    /// - new node sets: **excluded**
    #[default]
    Provisioning,

    // [authoritative empty]
    /// Node's storage is not expected to be accessed for reads or writes. The node is not
    /// considered as part of the replicated log cluster, and can be safely decommissioned.
    ///
    /// The node can never transition out of `Disabled` after it has transitioned into it.
    ///
    /// - should read from: **no**
    /// - can write to: **no**
    Disabled,

    // [authoritative]
    /// Node is not picked for new write sets, but it may still accept writes on existing nodesets,
    /// and it's included in critical metadata updates (seal, release, etc.).
    ///
    /// - should read from: **yes**
    /// - can write to: **yes**
    /// - should write to: **no**
    /// - new node sets: **excluded**
    ReadOnly,

    // [authoritative]
    /// Gone is logically equivalent to ReadOnly but it signifies that the node has been
    /// permanently lost along with all the data it might have had.
    /// Future versions of restate can decide to not even attempt to read from Gone nodes.
    ///
    /// - new node sets: **excluded**
    Gone,

    // [authoritative]
    /// Can be picked up in new write sets and accepts writes in existing write sets.
    ///
    /// - should read from: **yes**
    /// - can write to: **yes**
    /// - new node sets: **included**
    ReadWrite,

    // **[non-authoritative]**
    /// Node detected that some/all of its local storage has been lost. It cannot be used as an
    /// authoritative source for quorum-dependent queries.
    ///
    /// Some data might have permanently been lost. It behaves like ReadOnly in spread selectors,
    /// but participates non-authoritatively in f-majority checks. This node can transition back to
    /// `ReadWrite` if it has been repaired.
    ///
    /// - should read from: **may (non-quorum reads only)**
    /// - can write to: **no**
    DataLoss,
}

impl StorageState {
    pub fn can_write_to(&self) -> bool {
        use StorageState::*;
        match self {
            Provisioning | Disabled | Gone | DataLoss => false,
            ReadWrite | ReadOnly => true,
        }
    }

    pub fn should_write_to(&self) -> bool {
        use StorageState::*;
        match self {
            Provisioning | Disabled | ReadOnly | Gone | DataLoss => false,
            ReadWrite => true,
        }
    }

    // Nodes that may have data or might become readable in the future
    pub fn can_read_from(&self) -> bool {
        use StorageState::*;
        match self {
            Provisioning | ReadOnly | Gone | ReadWrite | DataLoss => true,
            Disabled => false,
        }
    }

    pub fn is_authoritative(&self) -> bool {
        use StorageState::*;
        match self {
            DataLoss => false,
            Disabled | Provisioning | ReadOnly | Gone | ReadWrite => true,
        }
    }

    /// Empty nodes are considered not part of the nodeset and they'll never join back.
    pub fn empty(&self) -> bool {
        matches!(self, StorageState::Disabled)
    }
}

#[derive(
    Clone,
    Debug,
    Copy,
    Default,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    derive_more::IsVariant,
    serde::Serialize,
    serde::Deserialize,
    strum::Display,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum MetadataServerState {
    /// The server is not considered as part of the metadata store cluster. Node can be safely
    /// decommissioned.
    Standby,
    /// The server is an active member of the metadata store cluster.
    Member,
    /// The server should try to automatically join a metadata store cluster.
    #[default]
    Provisioning,
}

/// State of a node that runs the [`Role::Worker`].
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    derive_more::IsVariant,
    serde::Serialize,
    serde::Deserialize,
    strum::Display,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
pub enum WorkerState {
    /// Worker is about to start. No partitions are running on this worker yet.
    #[default]
    Provisioning,
    /// Worker can be included in replica sets for running partitions.
    Active,
    /// Worker should no longer be added to new replica sets. However, it might still be part of
    /// existing replica sets.
    Draining,
    /// Worker is no longer part of any replica sets and it won't be added to new replica sets.
    Disabled,
}

#[derive(Clone, Default, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LogServerConfig {
    pub storage_state: StorageState,
}

#[derive(Clone, Default, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MetadataServerConfig {
    pub metadata_server_state: MetadataServerState,
}

#[derive(Clone, Default, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkerConfig {
    pub worker_state: WorkerState,
}

flexbuffers_storage_encode_decode!(NodesConfiguration);

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::num::NonZeroU64;
    use std::path::{Path, PathBuf};

    use bytes::BytesMut;

    use super::*;

    use restate_test_util::assert_eq;

    use crate::net::ProtocolVersion;
    use crate::net::codec::{WireDecode, WireEncode};
    use crate::net::metadata::MetadataUpdate;
    use crate::storage::StorageCodec;

    /// Compatibility fixtures written by released versions. See `tests/fixtures/README.md`.
    fn fixtures_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/nodes_config")
    }

    const FIXTURE_FINGERPRINT: u64 = 0x5245_5354_4154_4531;

    /// The live nodes of every node configuration fixture. A third node is removed.
    fn fixture_nodes(binary_version: &str) -> [NodeConfig; 2] {
        let binary_version = RestateVersion::new(binary_version.to_owned());
        [
            NodeConfig::builder()
                .name("node-1".to_owned())
                .current_generation(GenerationalNodeId::new(1, 3))
                .address("http://10.1.7.3:5122/".parse().unwrap())
                .location("us-east1.az1".parse().unwrap())
                .roles(Role::Admin | Role::Worker | Role::LogServer | Role::MetadataServer)
                .log_server_config(LogServerConfig {
                    storage_state: StorageState::ReadWrite,
                })
                .metadata_server_config(MetadataServerConfig {
                    metadata_server_state: MetadataServerState::Member,
                })
                .worker_config(WorkerConfig {
                    worker_state: WorkerState::Active,
                })
                .binary_version(binary_version.clone())
                .build(),
            NodeConfig::builder()
                .name("node-2".to_owned())
                .current_generation(GenerationalNodeId::new(2, 1))
                .address("unix:/run/restate/node-2/fabric.sock".parse().unwrap())
                .location("us-east1.az2".parse().unwrap())
                .roles(EnumSet::only(Role::Worker))
                .binary_version(binary_version)
                .build(),
        ]
    }

    /// Adds per-location fabric and control routes, as fixtures from versions with lists carry.
    fn with_address_lists(mut node: NodeConfig) -> NodeConfig {
        node.addresses = vec![
            QualifiedAddress {
                address: "http://10.1.7.3:5122/".parse().unwrap(),
                location: Some("us-east1.az1".parse().unwrap()),
            },
            QualifiedAddress {
                address: "https://node-1.example.com/".parse().unwrap(),
                location: None,
            },
        ];
        node.ctrl_addresses = vec![QualifiedAddress {
            address: "http://localhost:15122/".parse().unwrap(),
            location: Some("external".parse().unwrap()),
        }];
        node
    }

    /// Writes the node configuration fixture for the current version to `RESTATE_FIXTURE_PATH`,
    /// refusing to overwrite an existing file. Run it on a release tag; see the fixtures README.
    #[test]
    #[ignore = "writes a compatibility fixture"]
    fn write_nodes_config_fixture() {
        let path = std::env::var("RESTATE_FIXTURE_PATH").expect("RESTATE_FIXTURE_PATH is set");
        let mut config = NodesConfiguration::new(
            Version::MIN,
            "compat-fixture".to_owned(),
            ClusterFingerprint::try_from(FIXTURE_FINGERPRINT).unwrap(),
        );
        config.set_features(ClusterFeature::default_features());
        let [node_1, node_2] = fixture_nodes(RestateVersion::current().as_str());
        config.upsert_node(with_address_lists(node_1));
        config.upsert_node(node_2);
        config.upsert_node(
            NodeConfig::builder()
                .name("node-3".to_owned())
                .current_generation(GenerationalNodeId::new(3, 1))
                .address("http://10.1.7.5:5122/".parse().unwrap())
                .roles(EnumSet::only(Role::Worker))
                .binary_version(RestateVersion::current())
                .build(),
        );
        config.remove_node_unchecked(PlainNodeId::new(3));
        config.increment_version();

        let mut buf = BytesMut::new();
        StorageCodec::encode(&config, &mut buf).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap()
            .write_all(&buf)
            .unwrap();
    }

    #[test]
    fn decodes_nodes_config_fixtures() {
        let mut decoded = HashMap::default();
        for entry in std::fs::read_dir(fixtures_dir()).unwrap() {
            let path = entry.unwrap().path();
            let bytes = std::fs::read(&path).unwrap();
            let config = StorageCodec::decode::<NodesConfiguration, _>(&mut bytes.as_slice())
                .unwrap_or_else(|err| panic!("{}: {err}", path.display()));
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            decoded.insert(name, config);
        }

        // Written by v1.8.1, before address lists existed.
        let config = &decoded["v1.8.1.flexbuffers"];
        assert_eq!(config.cluster_name(), "compat-fixture");
        let fingerprint = ClusterFingerprint::try_from(FIXTURE_FINGERPRINT).unwrap();
        assert_eq!(config.cluster_fingerprint(), Some(fingerprint));
        for node in fixture_nodes("1.8.1") {
            assert_eq!(config.find_node_by_name(&node.name), Some(&node));
        }
        let removed = config.find_node_by_id(NodeId::new_plain(3));
        assert!(matches!(removed, Err(NodesConfigError::Deleted(_))));
    }

    /// A configuration of nodes N1, N2, ... with one role each, which last started with the given
    /// binary version, or recorded none.
    fn config_with(nodes: &[(Role, Option<&str>)]) -> NodesConfiguration {
        let mut config = NodesConfiguration::new_for_testing();
        for (id, (role, version)) in (1u32..).zip(nodes) {
            let mut node = NodeConfig::builder()
                .name(format!("node-{id}"))
                .current_generation(GenerationalNodeId::new(id, 1))
                .address("unix:/run/f.sock".parse().unwrap())
                .roles(EnumSet::only(*role))
                .binary_version(RestateVersion::current())
                .build();
            node.binary_version = version.map(|version| RestateVersion::new(version.into()));
            config.upsert_node(with_address_lists(node));
        }
        config
    }

    #[test]
    fn membership_writes_keep_address_lists_only_when_all_metadata_servers_do() {
        use Role::{MetadataServer as Meta, Worker};

        for (nodes, keep) in [
            (vec![(Meta, Some("1.9.0")), (Meta, Some("1.10.2"))], true),
            // Only metadata servers apply membership changes.
            (vec![(Meta, Some("1.9.0")), (Worker, Some("1.8.1"))], true),
            (vec![(Meta, Some("1.9.0")), (Meta, Some("1.8.1"))], false),
            // Pre-releases of 1.9.0 count; a 1.8.x pre-release does not.
            (
                vec![(Meta, Some("1.9.0-dev")), (Meta, Some("1.9.0-rc.1"))],
                true,
            ),
            (vec![(Meta, Some("1.8.2-dev"))], false),
            (vec![(Meta, None)], false),
        ] {
            let config = config_with(&nodes);
            assert_eq!(
                config.all_metadata_servers_keep_address_lists(),
                keep,
                "{nodes:?}"
            );
        }

        // A removed metadata server no longer counts.
        let mut config = config_with(&[(Meta, Some("1.9.0")), (Meta, Some("1.8.1"))]);
        config.remove_node_unchecked(PlainNodeId::new(2));
        assert!(config.all_metadata_servers_keep_address_lists());

        // Clearing touches nothing but the lists.
        let before = config.find_node_by_name("node-1").unwrap().clone();
        config.clear_address_lists();
        let expected = NodeConfig {
            addresses: Vec::new(),
            ctrl_addresses: Vec::new(),
            ..before
        };
        assert_eq!(config.find_node_by_name("node-1"), Some(&expected));
    }

    #[test]
    fn all_workers_run_at_least_counts_workers_that_may_run_partitions() {
        use Role::{MetadataServer as Meta, Worker};
        let v1_9_0 = SemanticRestateVersion::new(1, 9, 0);

        for (nodes, all) in [
            (
                vec![(Worker, Some("1.9.0")), (Worker, Some("1.10.2"))],
                true,
            ),
            // Pre-releases of 1.9.0 count.
            (
                vec![(Worker, Some("1.9.0-dev")), (Worker, Some("1.9.0-rc.1"))],
                true,
            ),
            // Only workers count.
            (vec![(Worker, Some("1.9.0")), (Meta, Some("1.8.1"))], true),
            (
                vec![(Worker, Some("1.9.0")), (Worker, Some("1.8.2"))],
                false,
            ),
            (vec![(Worker, Some("1.9.0")), (Worker, None)], false),
        ] {
            let config = config_with(&nodes);
            assert_eq!(config.all_workers_run_at_least(&v1_9_0), all, "{nodes:?}");
        }

        // Neither a disabled nor a removed worker counts.
        let mut config = config_with(&[
            (Worker, Some("1.9.0")),
            (Worker, Some("1.8.2")),
            (Worker, Some("1.8.1")),
        ]);
        let mut disabled = config
            .find_node_by_id(NodeId::new_plain(2))
            .unwrap()
            .clone();
        disabled.worker_config.worker_state = WorkerState::Disabled;
        config.upsert_node(disabled);
        config.remove_node_unchecked(PlainNodeId::new(3));
        assert!(config.all_workers_run_at_least(&v1_9_0));
    }

    #[test]
    fn address_lists_round_trip_and_are_omitted_when_empty() {
        let [node_1, node_2] = fixture_nodes(RestateVersion::current().as_str());
        let node_1 = with_address_lists(node_1);
        let mut config = NodesConfiguration::new_for_testing();
        config.upsert_node(node_1.clone());
        config.upsert_node(node_2.clone());

        let mut buf = BytesMut::new();
        StorageCodec::encode(&config, &mut buf).unwrap();
        let stored = StorageCodec::decode::<NodesConfiguration, _>(&mut buf).unwrap();
        let update = MetadataUpdate {
            container: MetadataContainer::NodesConfiguration(Arc::new(config)),
        };
        let bytes = update.encode_to_bytes(ProtocolVersion::V6).unwrap();
        let propagated = MetadataUpdate::try_decode(bytes, ProtocolVersion::V6).unwrap();
        let MetadataContainer::NodesConfiguration(propagated) = propagated.container else {
            panic!("expected a node configuration");
        };
        for decoded in [&stored, propagated.as_ref()] {
            assert_eq!(decoded.find_node_by_name("node-1"), Some(&node_1));
            assert_eq!(decoded.find_node_by_name("node-2"), Some(&node_2));
        }

        // Empty lists are left out, so such nodes serialize the way older versions wrote them.
        let json = serde_json::to_value(&node_2).unwrap();
        assert!(json.get("addresses").is_none(), "{json}");
        assert!(json.get("ctrl_addresses").is_none(), "{json}");
    }

    #[test]
    fn addresses_this_version_cannot_read_do_not_fail_decoding() {
        // A newer version may publish entries that this one rejects. Each is skipped, instead of
        // failing the decode of the whole configuration on every older node.
        let [node_1, _] = fixture_nodes(RestateVersion::current().as_str());
        let node_1 = with_address_lists(node_1);
        let mut config = NodesConfiguration::new_for_testing();
        config.upsert_node(node_1.clone());

        let unreadable = [
            serde_json::json!({"address": "http://10.1.7.9:5122/", "location": "us-east1.az1.rack7"}),
            serde_json::json!({"address": "https://bücher.example/"}),
            serde_json::json!({"address": "vsock:3:5122"}),
            serde_json::json!({"location": "us-east1"}),
            serde_json::json!("not an entry"),
        ];
        let mut json = serde_json::to_value(&config).unwrap();
        let node = json.pointer_mut("/nodes/0/1/Node").unwrap();
        // An unreadable control address decodes as absent instead.
        node["ctrl_address"] = serde_json::json!("vsock:3:5122");
        for list in ["addresses", "ctrl_addresses"] {
            let entries = node[list].as_array_mut().unwrap();
            // Interleave them with the readable entries.
            for (index, entry) in unreadable.iter().enumerate() {
                entries.insert((index * 2).min(entries.len()), entry.clone());
            }
        }

        let from_json: NodesConfiguration = serde_json::from_value(json.clone()).unwrap();
        // Flexbuffers is the storage and wire format for this value.
        let bytes = flexbuffers::to_vec(&json).unwrap();
        let from_flexbuffers: NodesConfiguration = flexbuffers::from_slice(&bytes).unwrap();
        for decoded in [&from_json, &from_flexbuffers] {
            assert_eq!(decoded.find_node_by_name("node-1"), Some(&node_1));
        }
    }

    #[test]
    fn decodes_addresses_from_newer_versions() {
        // A newer version may publish schemes this version cannot dial. The configuration must
        // still decode, keep those addresses exactly as written, and refuse to dial them.
        let mut config = NodesConfiguration::new_for_testing();
        let nodes: Vec<_> = [
            (1, "restate+unix:/run/ds.sock"),
            (2, "grpc+unix:/run/ctl.sock"),
        ]
        .into_iter()
        .map(|(id, ctrl_address)| {
            let node = NodeConfig::builder()
                .name(format!("node{id}"))
                .current_generation(GenerationalNodeId::new(id, 1))
                .address("unix:/run/fabric.sock".parse().unwrap())
                .ctrl_address(Some(ctrl_address.parse().unwrap()))
                .roles(EnumSet::only(Role::Worker))
                .binary_version(RestateVersion::current())
                .build();
            config.upsert_node(node.clone());
            node
        })
        .collect();

        let mut buf = BytesMut::new();
        StorageCodec::encode(&config, &mut buf).unwrap();
        let decoded = StorageCodec::decode::<NodesConfiguration, _>(&mut buf).unwrap();

        for (node, (dialable, written)) in nodes.iter().zip([
            (false, "restate+unix:/run/ds.sock"),
            (true, "grpc+unix:/run/ctl.sock"),
        ]) {
            let decoded_node = decoded.find_node_by_name(&node.name).unwrap();
            assert_eq!(decoded_node, node);
            let ctrl_address = decoded_node.ctrl_address().into_owned();
            assert_eq!(ctrl_address.to_string(), written);
            assert_eq!(ctrl_address.into_address().is_ok(), dialable);
        }
    }

    #[test]
    fn cluster_fingerprint_str_roundtrip() {
        let fingerprint = ClusterFingerprint::generate();
        let str = fingerprint.to_string();
        assert_eq!(11, str.len());
        assert_eq!(fingerprint, str.parse().unwrap());

        assert!(ClusterFingerprint::from_str("").is_err());
        assert!(ClusterFingerprint::from_str("5").is_err());
        assert!(ClusterFingerprint::from_str("00000000000").is_err());
        assert_eq!(
            ClusterFingerprint::from_str("01000000000").unwrap(),
            ClusterFingerprint(NonZeroU64::new(17700569142996992).unwrap())
        );
    }

    #[test]
    fn upsert_node() {
        let mut config = NodesConfiguration::new_for_testing();
        let address: AdvertisedAddress<_> = "unix:/tmp/my_socket".parse().unwrap();
        let roles = EnumSet::only(Role::Worker);
        let current_gen = GenerationalNodeId::new(1, 1);
        let node = NodeConfig::builder()
            .name("node1".to_owned())
            .current_generation(current_gen)
            .location("region1.zone1".parse().unwrap())
            .address(address.clone())
            .roles(roles)
            .binary_version(RestateVersion::current())
            .build();
        config.upsert_node(node.clone());

        let res = config.find_node_by_id(NodeId::new_plain(2));
        assert!(matches!(res, Err(NodesConfigError::UnknownNodeId(_))));

        // find by bad name.
        assert_eq!(None, config.find_node_by_name("nodeX"));

        // Find by plain id
        let found = config
            .find_node_by_id(NodeId::new_plain(1))
            .expect("known id");
        assert_eq!(&node, found);

        // Find by generational
        let found = config
            .find_node_by_id(NodeId::new_generational(1, 1))
            .expect("known id");
        assert_eq!(&node, found);

        // GenerationalNodeId type.
        let found = config.find_node_by_id(current_gen).expect("known id");
        assert_eq!(&node, found);

        // find by good name
        let found = config.find_node_by_name("node1").expect("known id");
        assert_eq!(&node, found);

        // wrong generation
        let future_gen = NodeId::new_generational(1, 2);
        let res = config.find_node_by_id(future_gen);
        assert!(matches!(
            res,
            Err(NodesConfigError::GenerationMismatch { expected, found })
            if expected == future_gen && found == current_gen
        ));

        // upsert with new generation
        let future_gen = NodeId::new_generational(1, 2);
        let node = NodeConfig::builder()
            .name(
                // change name
                "nodeX".to_owned(),
            )
            .current_generation(future_gen.as_generational().unwrap())
            .location("region1.zone1".parse().unwrap())
            .address(address)
            .roles(roles)
            .binary_version(RestateVersion::current())
            .build();
        config.upsert_node(node.clone());

        //  now new generation is found
        let found = config.find_node_by_id(future_gen).expect("found");
        assert_eq!(&node, found);

        // old gen is not
        let res = config.find_node_by_id(current_gen);
        assert!(matches!(
            res,
            Err(NodesConfigError::GenerationMismatch { expected, found })
            if expected == current_gen && found == future_gen
        ));

        // find by old name
        assert_eq!(None, config.find_node_by_name("node1"));

        // find by new name
        let found = config.find_node_by_name("nodeX").expect("known id");
        assert_eq!(&node, found);
    }

    #[test]
    fn remove_node() {
        let mut config = NodesConfiguration::new_for_testing();
        let address: AdvertisedAddress<_> = "unix:/tmp/my_socket".parse().unwrap();
        let node1 = NodeConfig {
            name: "node1".to_owned(),
            current_generation: GenerationalNodeId::new(1, 1),
            location: "region1.zone1".parse().unwrap(),
            address: address.clone(),
            addresses: Vec::new(),
            ctrl_address: None,
            ctrl_addresses: Vec::new(),
            roles: Role::Worker.into(),
            log_server_config: LogServerConfig::default(),
            metadata_server_config: MetadataServerConfig::default(),
            worker_config: WorkerConfig::default(),
            binary_version: Some(RestateVersion::current()),
        };
        let node2 = NodeConfig {
            name: "node2".to_owned(),
            current_generation: GenerationalNodeId::new(2, 1),
            location: "region1.zone1".parse().unwrap(),
            address,
            addresses: Vec::new(),
            ctrl_address: None,
            ctrl_addresses: Vec::new(),
            roles: Role::Worker.into(),
            log_server_config: LogServerConfig::default(),
            metadata_server_config: MetadataServerConfig::default(),
            worker_config: WorkerConfig::default(),
            binary_version: Some(RestateVersion::current()),
        };
        config.upsert_node(node1.clone());
        config.upsert_node(node2.clone());

        assert!(config.name_lookup.contains_key("node1"));
        let found = config.find_node_by_name("node1").expect("known id");
        assert_eq!(&node1, found);

        let found = config.find_node_by_name("node2").expect("known id");
        assert_eq!(&node2, found);
        config.remove_node_unchecked(1);

        assert_eq!(None, config.find_node_by_name("node1"));
        assert!(matches!(
            config.find_node_by_id(PlainNodeId::from(1)),
            Err(NodesConfigError::Deleted(NodeId::Plain(id)))
            if id == PlainNodeId::from(1)
        ));

        // really make sure we have removed it from the name lookup table
        assert!(!config.name_lookup.contains_key("node1"));
    }
}
