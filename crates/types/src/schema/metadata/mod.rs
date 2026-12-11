// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod lite;
mod openapi;
mod serde_hacks;
pub mod updater;

pub use lite::SchemaUnindexedLite;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use http::{HeaderName, HeaderValue};
use restate_encoding::{Arced, RestateEncoding};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_with::serde_as;

use restate_serde_util::MapAsVecItem;
use restate_util_time::FriendlyDuration;

use crate::config::{Configuration, InvocationRetryPolicyOptions};
use crate::deployment::{
    DeploymentAddress, Headers, HttpDeploymentAddress, LambdaDeploymentAddress,
};
use crate::identifiers::{DeploymentId, SubscriptionId};
use crate::invocation::{InvocationTargetType, ServiceType, WorkflowHandlerType};
use crate::live::Pinned;
use crate::metadata::GlobalMetadata;
use crate::net::address::{AdvertisedAddress, HttpIngressPort};
use crate::net::metadata::{MetadataContainer, MetadataKind};
use crate::retries::{RetryIter, RetryPolicy};
use crate::schema::deployment::{
    DeploymentResolver, DeploymentRouting, DeploymentType, ProtocolType, TagFallback,
};
use crate::schema::info::SchemaInfo;
use crate::schema::invocation_target::{
    DeploymentStatus, InputRules, InvocationAttemptOptions, InvocationTargetMetadata,
    InvocationTargetResolver, OnMaxAttempts, OutputRules, RetryPolicyRevision, StatePreloadPolicy,
};
use crate::schema::kafka::{
    DUPLICATED_KAFKA_CLUSTER_INFO_MESSAGE, KafkaCluster, KafkaClusterResolver,
};
use crate::schema::metadata::openapi::ServiceOpenAPI;
use crate::schema::service::{
    HandlerRetryPolicyMetadata, ServiceMetadataResolver, ServiceRetryPolicyMetadata,
};
use crate::schema::subscriptions::{
    KafkaSource, ListSubscriptionFilter, Subscription, SubscriptionResolver,
};
use crate::schema::{Redaction, deployment, service};
use crate::service_protocol::ServiceProtocolVersion;
use crate::time::MillisSinceEpoch;
use crate::{Version, Versioned, identifiers};

/// The persisted part of the schema registry, without the derived in-memory indexes.
///
/// This is what gets stored in the metadata store. Use `Schema` for lookups.
#[derive(derive_more::Debug, Clone, serde::Serialize, serde::Deserialize, bilrost::Message)]
#[serde(try_from = "serde_hacks::Schema", into = "serde_hacks::Schema")]
#[debug("SchemaUnindexed(version: {version})")]
pub struct SchemaUnindexed {
    /// This gets bumped on each update.
    #[bilrost(tag(1))]
    version: Version,

    #[bilrost(tag(2))]
    deployments: HashMap<DeploymentId, Deployment>,

    #[bilrost(tag(3))]
    subscriptions: HashMap<SubscriptionId, Subscription>,
    #[bilrost(tag(4))]
    kafka_clusters: HashMap<String, KafkaCluster>,

    // Temporary mixed-version coordination marker. In v1.8, once a schema is written or decoded
    // with Bilrost, this remains true so nodes without the experimental option also keep using
    // Bilrost for that schema.
    //
    // TODO(v1.9): Keep this field for compatibility with v1.8, but make new schemas default to
    // `true` and set it unconditionally whenever a legacy schema is modified. At that point the
    // experimental configuration option is no longer needed.
    // TODO(v1.10): Remove this field (including Bilrost tag 5), its serde compatibility plumbing,
    // and the conditional codec selection. Schema encoding can then always select Bilrost.
    #[bilrost(tag(5))]
    bilrost_encoded: bool,

    /// Where new invocations are routed. `None` until a deployment is first tagged, promoted or
    /// drained: until then, new invocations of each service go to the deployment with its latest
    /// revision, as before v1.8.2.
    ///
    /// Since v1.8.2
    #[bilrost(tag(6))]
    routes: Option<DeploymentRoutes>,
}

/// Where new invocations of each service are routed, without a deployment tag and with each tag.
///
/// Since v1.8.2
#[serde_as]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, bilrost::Message)]
struct DeploymentRoutes {
    /// For each service, the deployment that new invocations without a tag go to.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[bilrost(tag(1))]
    default: HashMap<String, DeploymentId>,
    /// For each tag, the deployment that new invocations of each service with that tag go to.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[bilrost(tag(2))]
    tagged: HashMap<String, HashMap<String, DeploymentId>>,
    /// The deployments drained since a route last led to them, with when they were drained.
    // flexbuffers only supports string-keyed maps, so this is stored as a vector of kv pairs.
    #[serde_as(as = "serde_with::Seq<(_, _)>")]
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[bilrost(tag(3))]
    drained: HashMap<DeploymentId, MillisSinceEpoch>,
    /// The deployments that other deployments replaced on all the routes that led to them, since
    /// a route last led to them, with when.
    #[serde_as(as = "serde_with::Seq<(_, _)>")]
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[bilrost(tag(4))]
    superseded: HashMap<DeploymentId, MillisSinceEpoch>,
    /// The deployments that only tags have routed new invocations to: the ones registered with a
    /// tag, until they are promoted.
    #[serde(default, skip_serializing_if = "HashSet::is_empty")]
    #[bilrost(tag(5))]
    tag_only: HashSet<DeploymentId>,
}

impl DeploymentRoutes {
    /// The routes that send each service to the deployment with its latest revision, as the
    /// schema does without routes.
    fn from_latest_revisions(latest: &HashMap<String, ActiveServiceRevision>) -> Self {
        Self {
            default: latest
                .iter()
                .map(|(service, revision)| (service.clone(), revision.deployment_id))
                .collect(),
            ..Default::default()
        }
    }

    fn is_tagged(&self, deployment_id: DeploymentId) -> bool {
        self.tagged
            .values()
            .any(|services| services.values().any(|id| *id == deployment_id))
    }

    /// Whether any route leads to the deployment.
    fn is_routed(&self, deployment_id: DeploymentId) -> bool {
        self.default.values().any(|id| *id == deployment_id) || self.is_tagged(deployment_id)
    }

    /// Whether the routes without a tag may fall back to the deployment when the one they lead to
    /// is removed. Never to one that was drained, that a tag routes to, or that only tags have
    /// routed to.
    fn is_default_fallback(&self, deployment_id: DeploymentId) -> bool {
        !self.drained.contains_key(&deployment_id)
            && !self.tag_only.contains(&deployment_id)
            && !self.is_tagged(deployment_id)
    }

    /// Records that the `displaced` deployments that no route leads to anymore were superseded
    /// at `now`.
    fn record_superseded(
        &mut self,
        displaced: impl IntoIterator<Item = DeploymentId>,
        now: MillisSinceEpoch,
    ) {
        for deployment_id in displaced {
            if !self.is_routed(deployment_id) {
                self.superseded.entry(deployment_id).or_insert(now);
            }
        }
    }

    /// Routes the services that a deployment starts serving like its other services: on every
    /// route that leads to it.
    fn route_added_services(
        &mut self,
        deployment_id: DeploymentId,
        added_services: &[String],
        now: MillisSinceEpoch,
    ) {
        let mut displaced = Vec::new();
        for services in std::iter::once(&mut self.default).chain(self.tagged.values_mut()) {
            if services.values().any(|id| *id == deployment_id) {
                for service_name in added_services {
                    displaced.extend(
                        services
                            .insert(service_name.clone(), deployment_id)
                            .filter(|previous| *previous != deployment_id),
                    );
                }
            }
        }
        self.record_superseded(displaced, now);
    }
}

/// Serializable data structure representing the schema registry
///
/// Do not leak the representation as this data structure, as it strictly depends on SchemaUpdater, SchemaRegistry and the Admin API.
#[derive(
    derive_more::Debug, Clone, Default, serde::Serialize, serde::Deserialize, derive_more::Deref,
)]
#[serde(from = "SchemaUnindexed", into = "SchemaUnindexed")]
#[debug("Schema(version: {})", unindexed.version)]
pub struct Schema {
    #[deref]
    unindexed: SchemaUnindexed,
    /// The revisions that new invocations without a deployment tag are routed to. Derived from
    /// `unindexed.deployments` and `unindexed.routes`, never persisted.
    active_service_revisions: HashMap<String, ActiveServiceRevision>,
    /// For each deployment tag, the revisions that new invocations with that tag are routed to.
    /// Derived from `unindexed.deployments` and `unindexed.routes`, never persisted.
    tagged_service_revisions: HashMap<String, HashMap<String, ActiveServiceRevision>>,
    /// Uncompressed size in bytes of the encoded value this schema was decoded from, never
    /// persisted. Cleared whenever the schema is modified in memory.
    ///
    /// Only feeds the `restate.schema.size.bytes` metric, which tracks the cost of every node
    /// decoding the whole schema as a single metadata value. Recorded at decode time because
    /// recomputing it with `encoded_len()` costs about half a decode.
    ///
    /// TODO: Remove this field and the metric once the schema moves out of the metadata store.
    uncompressed_size: Option<usize>,
}

impl Default for SchemaUnindexed {
    fn default() -> Self {
        Self {
            version: Version::INVALID,
            deployments: HashMap::default(),
            subscriptions: HashMap::default(),
            kafka_clusters: HashMap::default(),
            // TODO(v1.9): Change this to `true` to make Bilrost the default for new schemas. Do not
            // remove the field until v1.10; v1.9 still needs it to coordinate with v1.8 nodes.
            bilrost_encoded: false,
            routes: None,
        }
    }
}

impl SchemaUnindexed {
    pub fn verify(&self) -> Result<(), UnknownDeploymentType> {
        for deployment in self.deployments.values() {
            deployment.verify()?
        }

        Ok(())
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn is_bilrost_encoded(&self) -> bool {
        self.bilrost_encoded
    }
}

impl From<SchemaUnindexed> for Schema {
    fn from(unindexed: SchemaUnindexed) -> Self {
        let (active_service_revisions, tagged_service_revisions) =
            ActiveServiceRevision::create_indexes(&unindexed);
        Self {
            active_service_revisions,
            tagged_service_revisions,
            unindexed,
            uncompressed_size: None,
        }
    }
}

impl From<Schema> for SchemaUnindexed {
    fn from(schema: Schema) -> Self {
        schema.unindexed
    }
}

impl Schema {
    /// Empty schema at [`Version::MIN`], written when provisioning the cluster.
    pub fn initial() -> Self {
        let mut schema = Self::default();
        schema.unindexed.version = Version::MIN;
        schema
    }

    /// Force the schema version to the next version
    ///
    /// Note: this is currently only used by metadata migration
    /// to force update of the schema from v1.
    pub fn touch(&mut self) {
        self.unindexed.version = self.unindexed.version.next();
        self.uncompressed_size = None;
    }

    /// Uncompressed size in bytes of the encoded schema this was decoded from. The cost of
    /// decoding a schema grows with it. `None` if the schema was created or modified in memory.
    pub fn uncompressed_size(&self) -> Option<usize> {
        self.uncompressed_size
    }

    pub(crate) fn with_uncompressed_size(mut self, uncompressed_size: usize) -> Self {
        self.uncompressed_size = Some(uncompressed_size);
        self
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn set_bilrost_encoded(&mut self, enabled: bool) {
        self.unindexed.bilrost_encoded = enabled;
    }

    /// The revision of the service that a new invocation with the deployment tag `tag` is routed
    /// to. Without a tag, only the revision that the invocations without a tag go to: never a
    /// tagged one.
    fn active_service_revision(
        &self,
        service_name: &str,
        tag: Option<&str>,
        fallback: TagFallback,
    ) -> Option<&ActiveServiceRevision> {
        let Some(tag) = tag else {
            return self.active_service_revisions.get(service_name);
        };
        self.tagged_service_revisions
            .get(tag)
            .and_then(|services| services.get(service_name))
            .or_else(|| match fallback {
                TagFallback::None => None,
                TagFallback::DefaultIfMissing => self.active_service_revisions.get(service_name),
            })
    }

    /// The metadata of the handler `handler_name` of the service revision on the deployment
    /// `deployment_id`, as an invocation target.
    fn invocation_target_metadata(
        &self,
        deployment_id: &DeploymentId,
        service_revision: &ServiceRevision,
        handler_name: &str,
    ) -> Option<InvocationTargetMetadata> {
        let handler = service_revision.handlers.get(handler_name)?;

        let configuration = Configuration::pinned();

        let completion_retention =
            if handler.target_ty == InvocationTargetType::Workflow(WorkflowHandlerType::Workflow) {
                configuration
                    .clamp_workflow_completion_retention(
                        handler
                            .workflow_completion_retention
                            .or(service_revision.workflow_completion_retention)
                            .or_else(|| {
                                configuration
                                    .invocation
                                    .default_workflow_completion_retention
                                    .to_non_zero_std()
                            }),
                    )
                    .0
                    .unwrap_or(Duration::ZERO)
            } else {
                configuration
                    .clamp_idempotency_retention(
                        handler
                            .idempotency_retention
                            .or(service_revision.idempotency_retention)
                            .or_else(|| {
                                configuration
                                    .invocation
                                    .default_idempotency_retention
                                    .to_non_zero_std()
                            }),
                    )
                    .0
                    .unwrap_or(Duration::ZERO)
            };
        let journal_retention = configuration
            .clamp_journal_retention(
                handler
                    .journal_retention
                    .or(service_revision.journal_retention)
                    .or_else(|| {
                        configuration
                            .invocation
                            .default_journal_retention
                            .to_non_zero_std()
                    }),
            )
            .0
            .unwrap_or(Duration::ZERO);

        let deployment_status = self
            .deployments
            .get(deployment_id)
            .map(|dp| {
                if ServiceProtocolVersion::is_acceptable_for_new_invocations(
                    *dp.supported_protocol_versions.start(),
                    *dp.supported_protocol_versions.end(),
                ) {
                    DeploymentStatus::Enabled
                } else {
                    DeploymentStatus::Deprecated(dp.id)
                }
            })
            // It should never happen that the deployment doesn't exist,
            // this is an invalid schema registry otherwise.
            // But let's not panic yet, this will fail later on.
            .unwrap_or_default();

        Some(InvocationTargetMetadata {
            public: handler.public.unwrap_or(service_revision.public),
            completion_retention,
            journal_retention,
            target_ty: handler.target_ty,
            input_rules: Arc::clone(&handler.input_rules),
            output_rules: Arc::clone(&handler.output_rules),
            deployment_status,
        })
    }

    fn service_metadata(&self, revision: &ActiveServiceRevision) -> service::ServiceMetadata {
        let protocol_type = self
            .deployments
            .get(&revision.deployment_id)
            .and_then(|dp| dp.ty.as_ref().map(|ty| ty.protocol_type()));
        revision.as_service_metadata(protocol_type)
    }
}

impl GlobalMetadata for Schema {
    const KEY: &'static str = "schema_registry";

    const KIND: MetadataKind = MetadataKind::Schema;

    fn into_container(self: Arc<Self>) -> MetadataContainer {
        MetadataContainer::Schema(self)
    }
}

impl Versioned for SchemaUnindexed {
    fn version(&self) -> Version {
        self.version
    }
}

impl Versioned for Schema {
    fn version(&self) -> Version {
        self.version
    }
}

mod storage {
    use bytes::BytesMut;

    use restate_platform::storage::{
        StorageCodecKind, StorageDecode, StorageDecodeError, StorageEncode, StorageEncodeError,
    };

    use super::{Schema, SchemaUnindexed};
    use crate::config::Configuration;
    use crate::storage;

    impl StorageEncode for SchemaUnindexed {
        fn default_codec(&self) -> StorageCodecKind {
            // TODO(v1.9): return `StorageCodecKind::ZstdBilrostDefault` unconditionally.
            if self.bilrost_encoded {
                StorageCodecKind::ZstdBilrostDefault
            } else {
                StorageCodecKind::FlexbuffersSerde
            }
        }

        fn encode(&self, buf: &mut BytesMut) -> Result<(), StorageEncodeError> {
            match self.default_codec() {
                StorageCodecKind::FlexbuffersSerde => {
                    storage::encode::encode_serde(self, buf, self.default_codec())
                }
                StorageCodecKind::ZstdBilrostDefault => storage::encode::encode_bilrost_zstd(
                    self,
                    buf,
                    Configuration::pinned().common.schema_compression_level(),
                ),
                _ => unreachable!("unsupported StorageCodecKind"),
            }
        }
    }

    /// Decodes a [`SchemaUnindexed`] and returns the uncompressed size of its encoding in bytes.
    fn decode_with_size<B: bytes::Buf>(
        buf: B,
        kind: StorageCodecKind,
    ) -> Result<(SchemaUnindexed, usize), StorageDecodeError> {
        let (schema, uncompressed) = match kind {
            StorageCodecKind::FlexbuffersSerde => {
                let uncompressed = buf.remaining();
                (
                    storage::decode::decode_serde::<SchemaUnindexed, _>(buf, kind)?,
                    uncompressed,
                )
            }
            StorageCodecKind::ZstdBilrostDefault => {
                let (mut schema, uncompressed) =
                    storage::decode::decode_bilrost_zstd_with_len::<SchemaUnindexed, _>(buf)?;
                // TODO(v1.10): Remove this assignment together with `bilrost_encoded`.
                schema.bilrost_encoded = true;
                (schema, uncompressed)
            }
            _ => return Err(StorageDecodeError::UnsupportedCodecKind(kind)),
        };

        schema
            .verify()
            .map_err(|err| StorageDecodeError::DecodeValue(err.into()))?;

        Ok((schema, uncompressed))
    }

    impl StorageDecode for SchemaUnindexed {
        fn decode<B: bytes::Buf>(buf: B, kind: StorageCodecKind) -> Result<Self, StorageDecodeError>
        where
            Self: Sized,
        {
            decode_with_size(buf, kind).map(|(schema, _)| schema)
        }
    }

    impl StorageEncode for Schema {
        fn default_codec(&self) -> StorageCodecKind {
            self.unindexed.default_codec()
        }

        fn encode(&self, buf: &mut BytesMut) -> Result<(), StorageEncodeError> {
            self.unindexed.encode(buf)
        }
    }

    impl StorageDecode for Schema {
        fn decode<B: bytes::Buf>(buf: B, kind: StorageCodecKind) -> Result<Self, StorageDecodeError>
        where
            Self: Sized,
        {
            decode_with_size(buf, kind)
                .map(|(schema, size)| Schema::from(schema).with_uncompressed_size(size))
        }
    }
}

// -- Data model

#[derive(Debug, Clone)]
struct ActiveServiceRevision {
    deployment_id: DeploymentId,
    service_revision: Arc<ServiceRevision>,
}

impl ActiveServiceRevision {
    fn as_service_metadata(
        &self,
        served_using_protocol_type: Option<ProtocolType>,
    ) -> service::ServiceMetadata {
        self.service_revision
            .to_service_metadata(self.deployment_id, served_using_protocol_type)
    }

    /// The revisions that new invocations are routed to: without a deployment tag, and for each
    /// tag.
    #[allow(clippy::type_complexity)]
    fn create_indexes(
        unindexed: &SchemaUnindexed,
    ) -> (
        HashMap<String, Self>,
        HashMap<String, HashMap<String, Self>>,
    ) {
        let Some(routes) = &unindexed.routes else {
            return (
                Self::create_index(unindexed.deployments.values()),
                HashMap::new(),
            );
        };

        let resolve = |services: &HashMap<String, DeploymentId>| -> HashMap<String, Self> {
            services
                .iter()
                .filter_map(|(service_name, deployment_id)| {
                    // Routes to a missing deployment or service are ignored defensively: the
                    // updater never leaves one behind.
                    let service_revision = unindexed
                        .deployments
                        .get(deployment_id)?
                        .services
                        .get(service_name)?;
                    Some((
                        service_name.clone(),
                        Self {
                            deployment_id: *deployment_id,
                            service_revision: Arc::clone(service_revision),
                        },
                    ))
                })
                .collect()
        };

        (
            resolve(&routes.default),
            routes
                .tagged
                .iter()
                .map(|(tag, services)| (tag.clone(), resolve(services)))
                .filter(|(_, services)| !services.is_empty())
                .collect(),
        )
    }

    /// The latest revision of each service, the one that new invocations are routed to while the
    /// schema has no routes.
    fn create_index<'a>(
        deployments: impl IntoIterator<Item = &'a Deployment>,
    ) -> HashMap<String, Self> {
        let mut active_service_revisions = HashMap::new();
        for deployment in deployments {
            for service in deployment.services.values() {
                active_service_revisions
                    .entry(service.name.clone())
                    .and_modify(|registered_service_revision: &mut ActiveServiceRevision| {
                        // Deployments are visited in arbitrary order. The deployment id breaks
                        // ties between equal revisions so that every node picks the same one.
                        if (
                            registered_service_revision.service_revision.revision,
                            registered_service_revision.deployment_id,
                        ) < (service.revision, deployment.id)
                        {
                            *registered_service_revision = ActiveServiceRevision {
                                deployment_id: deployment.id,
                                service_revision: Arc::clone(service),
                            }
                        }
                    })
                    .or_insert(ActiveServiceRevision {
                        deployment_id: deployment.id,
                        service_revision: Arc::clone(service),
                    });
            }
        }
        active_service_revisions
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, bilrost::Message)]
struct DeliveryOptions {
    #[serde(
        with = "serde_with::As::<serde_with::FromInto<restate_serde_util::SerdeableHeaderHashMap>>"
    )]
    #[bilrost(tag = 1, encoding(map<RestateEncoding, RestateEncoding>))]
    pub additional_headers: HashMap<HeaderName, HeaderValue>,
}

impl DeliveryOptions {
    fn new(additional_headers: HashMap<HeaderName, HeaderValue>) -> Self {
        Self { additional_headers }
    }
}

/// Since v1.7.0
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, bilrost::Message)]
pub struct DeploymentLimits {
    /// Maximum number of concurrent invocations per node for this deployment.
    /// A value of 0 means unlimited.
    #[serde(default)]
    #[bilrost(tag = 1)]
    pub invocations: u64,
}

#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, bilrost::Message)]
struct Deployment {
    #[bilrost(tag = 1)]
    id: DeploymentId,
    // NOTE: ty is a required field never set it to None
    // it's only Option to work around bilrost encoding limitation
    // for enum types with no default empty variant
    #[bilrost(oneof(2, 3))]
    ty: Option<DeploymentType>,
    #[bilrost(tag = 4)]
    delivery_options: DeliveryOptions,
    #[bilrost(tag = 5)]
    supported_protocol_versions: RangeInclusive<i32>,

    /// Declared SDK during discovery
    #[bilrost(tag = 6)]
    sdk_version: Option<String>,
    #[bilrost(tag = 7)]
    created_at: MillisSinceEpoch,

    /// User provided metadata during registration
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[bilrost(tag = 8)]
    metadata: HashMap<String, String>,

    #[serde_as(as = "restate_serde_util::MapAsVec")]
    #[bilrost(tag = 9, encoding(map<general_packed, Arced>))]
    services: HashMap<String, Arc<ServiceRevision>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    #[bilrost(tag = 10)]
    limits: Option<DeploymentLimits>,
}

impl MapAsVecItem for Deployment {
    type Key = DeploymentId;

    fn key(&self) -> Self::Key {
        self.id
    }
}

impl Deployment {
    pub fn verify(&self) -> Result<(), UnknownDeploymentType> {
        if self.ty.is_none() {
            return Err(UnknownDeploymentType(self.id));
        }

        Ok(())
    }

    fn to_deployment(&self) -> deployment::Deployment {
        deployment::Deployment {
            id: self.id,
            ty: self.ty.clone().expect("required field"),
            supported_protocol_versions: self.supported_protocol_versions.clone(),
            sdk_version: self.sdk_version.clone(),
            created_at: self.created_at,
            metadata: self.metadata.clone(),
            additional_headers: self.delivery_options.additional_headers.clone(),
            info: vec![],
        }
    }
    /// This returns true if the two deployments are to be considered the "same".
    pub fn semantic_eq_with_address_and_headers(
        &self,
        other_addess: &DeploymentAddress,
        other_additional_headers: &Headers,
    ) -> bool {
        let ty = self.ty.as_ref().expect("required field");
        match (ty, other_addess) {
            (
                DeploymentType::Http {
                    address: this_address,
                    ..
                },
                DeploymentAddress::Http(HttpDeploymentAddress {
                    uri: other_address, ..
                }),
            ) => deployment::Deployment::semantic_eq_http(
                this_address,
                other_address,
                &self.delivery_options.additional_headers,
                other_additional_headers,
            ),
            (
                DeploymentType::Lambda { arn: this_arn, .. },
                DeploymentAddress::Lambda(LambdaDeploymentAddress { arn: other_arn, .. }),
            ) => deployment::Deployment::semantic_eq_lambda(this_arn, other_arn),
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("invalid deployment has unknown deployment type")]
pub struct UnknownDeploymentType(pub DeploymentId);

#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, bilrost::Message)]
struct ServiceRevision {
    /// Fully qualified name of the service
    #[bilrost(tag(1))]
    name: String,

    #[serde_as(as = "restate_serde_util::MapAsVec")]
    #[bilrost(tag(2))]
    handlers: HashMap<String, Handler>,

    #[bilrost(tag(3))]
    ty: ServiceType,

    /// Documentation of the service, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(4))]
    documentation: Option<String>,
    /// Additional service metadata, as propagated by the SDKs.
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    #[bilrost(tag(5))]
    metadata: HashMap<String, String>,
    /// Latest revision of the service.
    #[bilrost(tag(6))]
    revision: identifiers::ServiceRevision,

    /// If true, the service can be invoked through the ingress.
    /// If false, the service can be invoked only from another Restate service.
    #[bilrost(tag(7))]
    public: bool,

    /// The retention duration of idempotent requests for this service.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[bilrost(tag(8))]
    idempotency_retention: Option<Duration>,

    /// The retention duration of workflows. Only available on workflow services.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[bilrost(tag(9))]
    workflow_completion_retention: Option<Duration>,

    /// The journal retention. When set, this applies to all requests to all handlers of this service.
    ///
    /// In case the invocation has an idempotency key, the `idempotency_retention` caps the maximum `journal_retention` time.
    /// In case the invocation targets a workflow handler, the `workflow_completion_retention` caps the maximum `journal_retention` time.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[bilrost(tag(10))]
    journal_retention: Option<Duration>,

    /// This timer guards against stalled service/handler invocations. Once it expires,
    /// Restate triggers a graceful termination by asking the service invocation to
    /// suspend (which preserves intermediate progress).
    ///
    /// The 'abort timeout' is used to abort the invocation, in case it doesn't react to
    /// the request to suspend.
    ///
    /// This overrides the default inactivity timeout set in invoker options.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[bilrost(tag(11))]
    inactivity_timeout: Option<Duration>,

    /// This timer guards against stalled service/handler invocations that are supposed to
    /// terminate. The abort timeout is started after the 'inactivity timeout' has expired
    /// and the service/handler invocation has been asked to gracefully terminate. Once the
    /// timer expires, it will abort the service/handler invocation.
    ///
    /// This timer potentially **interrupts** user code. If the user code needs longer to
    /// gracefully terminate, then this value needs to be set accordingly.
    ///
    /// This overrides the default abort timeout set in invoker options.
    #[serde(
        with = "serde_with::As::<Option<FriendlyDuration>>",
        skip_serializing_if = "Option::is_none",
        default
    )]
    #[bilrost(tag(12))]
    abort_timeout: Option<Duration>,

    // TODO(v1.9): remove `enable_lazy_state`; it is superseded by `state_preload_policy` and only
    //  kept (dual-written) so a rollback to the previous minor can still read the lazy-state flag.
    /// If true, lazy state will be enabled for all invocations to this service.
    /// This is relevant only for Workflows and Virtual Objects.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[bilrost(tag(13))]
    enable_lazy_state: Option<bool>,

    /// Service-level state preload policy. Read in preference to the deprecated `enable_lazy_state`
    /// field above; falls back to it when unset (i.e. for schemas written before this field existed).
    ///
    /// TODO(v1.9): make mandatory (drop the `Option`) once `enable_lazy_state` is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(19))]
    state_preload_policy: Option<StatePreloadPolicy>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    #[bilrost(tag(14))]
    retry_policy_initial_interval: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(15))]
    retry_policy_exponentiation_factor: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(16))]
    retry_policy_max_attempts: Option<NonZeroUsize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    #[bilrost(tag(17))]
    retry_policy_max_interval: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(18))]
    retry_policy_on_max_attempts: Option<OnMaxAttempts>,
    /// If false, invocations of this service are never preempted, i.e. eagerly suspended to free
    /// up concurrency capacity for other invocations. Unset means preemptable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag(20))]
    preemptable: Option<bool>,

    /// This is a cache for the computed value of ServiceOpenAPI
    #[serde(skip)]
    #[bilrost(ignore(default_empty_openapi_cache()))]
    service_openapi_cache: Arc<ArcSwapOption<ServiceOpenAPI>>,
}

fn default_empty_openapi_cache() -> Arc<ArcSwapOption<ServiceOpenAPI>> {
    Arc::new(ArcSwapOption::empty())
}

impl MapAsVecItem for ServiceRevision {
    type Key = String;

    fn key(&self) -> Self::Key {
        self.name.clone()
    }
}

impl ServiceRevision {
    fn to_service_metadata(
        &self,
        deployment_id: DeploymentId,
        served_using_protocol_type: Option<ProtocolType>,
    ) -> service::ServiceMetadata {
        let configuration = Configuration::pinned();

        let mut retry_policy = configuration.resolve_default_retry_policy();
        retry_policy.merge_with_service_revision_overrides(self);

        let mut info = vec![];

        if let Some(inactivity_timeout) = self.inactivity_timeout
            && served_using_protocol_type == Some(ProtocolType::RequestResponse)
        {
            info.push(
                SchemaInfo::new_with_code(
                    &restate_errors::RT0021,
                    format!("The configured inactivity_timeout {} will not be applied because the service is exposed in Request/Response mode.", FriendlyDuration::new(inactivity_timeout))
                )
            )
        }

        let (journal_retention, got_journal_retention_clamped) = configuration
            .clamp_journal_retention(self.journal_retention.or_else(|| {
                configuration
                    .invocation
                    .default_journal_retention
                    .to_non_zero_std()
            }));
        if got_journal_retention_clamped {
            info.push(SchemaInfo::new_with_code(
                &restate_errors::RT0022,
                "The configured journal_retention is clamped to the maximum server limit."
                    .to_string(),
            ))
        }

        let (idempotency_retention, got_idempotency_retention_clamped) = configuration
            .clamp_idempotency_retention(self.idempotency_retention.or_else(|| {
                configuration
                    .invocation
                    .default_idempotency_retention
                    .to_non_zero_std()
            }));
        if got_idempotency_retention_clamped {
            info.push(SchemaInfo::new_with_code(
                &restate_errors::RT0022,
                "The configured idempotency_retention is clamped to the maximum server limit."
                    .to_string(),
            ))
        }

        let workflow_completion_retention = if self.ty == ServiceType::Workflow {
            let requested = self
                .handlers
                .iter()
                .find(|(_, h)| h.workflow_completion_retention.is_some())
                .and_then(|(_, h)| h.workflow_completion_retention)
                .or(self.workflow_completion_retention)
                .or_else(|| {
                    configuration
                        .invocation
                        .default_workflow_completion_retention
                        .to_non_zero_std()
                });
            let (clamped, got_clamped) =
                configuration.clamp_workflow_completion_retention(requested);
            if got_clamped {
                info.push(SchemaInfo::new_with_code(
                    &restate_errors::RT0022,
                    "The configured workflow_completion_retention is clamped to the maximum server limit."
                        .to_string(),
                ))
            }
            Some(clamped.unwrap_or(Duration::ZERO))
        } else {
            None
        };

        service::ServiceMetadata {
            name: self.name.clone(),
            handlers: self
                .handlers
                .iter()
                .map(|(name, handler)| {
                    (
                        name.clone(),
                        handler.as_handler_metadata(
                            &configuration,
                            self.public,
                            self.preemptable.unwrap_or(true),
                            served_using_protocol_type,
                        ),
                    )
                })
                .collect(),
            ty: self.ty,
            documentation: self.documentation.clone(),
            metadata: self.metadata.clone(),
            deployment_id,
            revision: self.revision,
            public: self.public,
            idempotency_retention: idempotency_retention.unwrap_or(Duration::ZERO),
            workflow_completion_retention,
            journal_retention,
            inactivity_timeout: if served_using_protocol_type == Some(ProtocolType::RequestResponse)
            {
                Duration::ZERO
            } else {
                self.inactivity_timeout
                    .unwrap_or_else(|| configuration.worker.invoker.inactivity_timeout.into())
            },
            abort_timeout: self
                .abort_timeout
                .unwrap_or_else(|| configuration.worker.invoker.abort_timeout.into()),
            enable_lazy_state: self.enable_lazy_state.unwrap_or(false),
            state_preload_policy: self.state_preload_policy.clone().unwrap_or_default(),
            preemptable: self.preemptable.unwrap_or(true),
            retry_policy,
            info,
        }
    }

    fn as_openapi_spec(
        &self,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> serde_json::Value {
        let service_openapi = {
            let cached_openapi = self.service_openapi_cache.load();
            if let Some(result) = cached_openapi.as_ref() {
                Arc::clone(result)
            } else {
                // Not present, compute it!
                let computed = Arc::new(ServiceOpenAPI::infer(
                    &self.name,
                    self.ty,
                    &self.metadata,
                    &self.handlers,
                ));
                self.service_openapi_cache.store(Some(computed.clone()));
                computed
            }
        };

        service_openapi.to_openapi_contract(
            &self.name,
            ingress_address,
            self.documentation.as_deref(),
            self.revision,
        )
    }
}

#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, bilrost::Message)]
struct Handler {
    #[bilrost(tag = 1)]
    name: String,
    #[bilrost(tag = 2)]
    target_ty: InvocationTargetType,
    #[bilrost(tag = 3, encoding(Arced))]
    input_rules: Arc<InputRules>,
    #[bilrost(tag = 4, encoding(Arced))]
    output_rules: Arc<OutputRules>,
    /// Override of public for this handler. If unspecified, the `public` from `service` is used instead.
    #[bilrost(tag = 5)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    public: Option<bool>,
    #[bilrost(tag = 6)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    idempotency_retention: Option<Duration>,
    #[bilrost(tag = 7)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workflow_completion_retention: Option<Duration>,
    #[bilrost(tag = 8)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    journal_retention: Option<Duration>,
    #[bilrost(tag = 9)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inactivity_timeout: Option<Duration>,
    #[bilrost(tag = 10)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    abort_timeout: Option<Duration>,
    #[bilrost(tag = 11)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    documentation: Option<String>,
    // TODO(v1.9): remove `enable_lazy_state`; it is superseded by `state_preload_policy` and only
    //  kept (dual-written) so a rollback to the previous minor can still read the lazy-state flag.
    #[bilrost(tag = 12)]
    #[serde(skip_serializing_if = "Option::is_none", default)]
    enable_lazy_state: Option<bool>,
    /// Handler-level state preload policy, overriding the service-level one when set. Read in
    /// preference to the deprecated `enable_lazy_state` field above; falls back to it when unset
    /// (i.e. for schemas written before this field existed).
    ///
    /// TODO(v1.9): make mandatory (drop the `Option`) once `enable_lazy_state` is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[bilrost(tag = 19)]
    state_preload_policy: Option<StatePreloadPolicy>,
    #[bilrost(tag = 13)]
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    metadata: HashMap<String, String>,
    #[bilrost(tag = 14)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    retry_policy_initial_interval: Option<Duration>,
    #[bilrost(tag = 15)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_policy_exponentiation_factor: Option<f32>,
    #[bilrost(tag = 16)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_policy_max_attempts: Option<NonZeroUsize>,
    #[bilrost(tag = 17)]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "serde_with::As::<Option<FriendlyDuration>>"
    )]
    retry_policy_max_interval: Option<Duration>,
    #[bilrost(tag = 18)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_policy_on_max_attempts: Option<OnMaxAttempts>,
    /// Whether invocations of this handler can be preempted, i.e. eagerly suspended to free up
    /// concurrency capacity for other invocations. Unset means the service setting applies.
    #[bilrost(tag = 20)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    preemptable: Option<bool>,
}

impl MapAsVecItem for Handler {
    type Key = String;

    fn key(&self) -> Self::Key {
        self.name.clone()
    }
}

impl Handler {
    fn as_handler_metadata(
        &self,
        configuration: &Pinned<Configuration>,
        service_level_public: bool,
        service_level_preemptable: bool,
        served_using_protocol_type: Option<ProtocolType>,
    ) -> service::HandlerMetadata {
        let mut info = vec![];
        if let Some(inactivity_timeout) = self.inactivity_timeout
            && served_using_protocol_type == Some(ProtocolType::RequestResponse)
        {
            info.push(
                SchemaInfo::new_with_code(
                    &restate_errors::RT0021,
                    format!("The configured inactivity_timeout {} will not be applied because the handler is exposed in Request/Response mode.", FriendlyDuration::new(inactivity_timeout))
                )
            )
        }

        let (journal_retention, got_journal_retention_clamped) =
            configuration.clamp_journal_retention(self.journal_retention);
        if got_journal_retention_clamped {
            info.push(SchemaInfo::new_with_code(
                &restate_errors::RT0022,
                "The configured journal_retention is clamped to the maximum server limit."
                    .to_string(),
            ))
        }

        let (idempotency_retention, got_idempotency_retention_clamped) =
            configuration.clamp_idempotency_retention(self.idempotency_retention);
        if got_idempotency_retention_clamped {
            info.push(SchemaInfo::new_with_code(
                &restate_errors::RT0022,
                "The configured idempotency_retention is clamped to the maximum server limit."
                    .to_string(),
            ))
        }

        service::HandlerMetadata {
            name: self.name.clone(),
            ty: self.target_ty.into(),
            documentation: self.documentation.clone(),
            metadata: self.metadata.clone(),
            public: self.public.unwrap_or(service_level_public),
            input_description: self.input_rules.to_string(),
            output_description: self.output_rules.to_string(),
            input_json_schema: self.input_rules.json_schema(),
            output_json_schema: self.output_rules.json_schema(),
            idempotency_retention,
            journal_retention,
            inactivity_timeout: if served_using_protocol_type == Some(ProtocolType::RequestResponse)
            {
                None
            } else {
                self.inactivity_timeout
            },
            abort_timeout: self.abort_timeout,
            enable_lazy_state: self.enable_lazy_state,
            state_preload_policy: self.state_preload_policy.clone(),
            preemptable: self.preemptable.unwrap_or(service_level_preemptable),
            retry_policy: HandlerRetryPolicyMetadata {
                initial_interval: self.retry_policy_initial_interval,
                exponentiation_factor: self.retry_policy_exponentiation_factor,
                max_attempts: self.retry_policy_max_attempts,
                max_interval: self.retry_policy_max_interval,
                on_max_attempts: self.retry_policy_on_max_attempts,
            },
            info,
        }
    }
}

/// The latest revision of a service among `revisions` that has the handler.
fn latest_with_handler<'a>(
    revisions: impl IntoIterator<Item = (DeploymentId, &'a ServiceRevision)>,
    handler_name: &str,
) -> Option<(DeploymentId, &'a ServiceRevision)> {
    revisions
        .into_iter()
        .filter(|(_, revision)| revision.handlers.contains_key(handler_name))
        .max_by_key(|(deployment_id, revision)| (revision.revision, *deployment_id))
}

// --- Interface implementations

impl DeploymentResolver for Schema {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<deployment::Deployment> {
        self.resolve_latest_deployment_for_service_with_tag(service_name, None, TagFallback::None)
    }

    fn resolve_latest_deployment_for_service_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
        fallback: TagFallback,
    ) -> Option<deployment::Deployment> {
        let active_service_revision =
            self.active_service_revision(service_name.as_ref(), tag, fallback)?;
        self.deployments
            .get(&active_service_revision.deployment_id)
            .map(|dp| dp.to_deployment())
    }

    fn get_deployment_routing(&self, deployment_id: &DeploymentId) -> DeploymentRouting {
        let routes_to = |services: &HashMap<String, ActiveServiceRevision>| {
            services
                .values()
                .any(|revision| revision.deployment_id == *deployment_id)
        };
        let mut tags: Vec<_> = self
            .tagged_service_revisions
            .iter()
            .filter(|(_, services)| routes_to(services))
            .map(|(tag, _)| tag.clone())
            .collect();
        tags.sort_unstable();
        let routes = self.routes.as_ref();
        DeploymentRouting {
            default: routes_to(&self.active_service_revisions),
            tags,
            drained_at: routes.and_then(|routes| routes.drained.get(deployment_id).copied()),
            superseded_at: routes.and_then(|routes| routes.superseded.get(deployment_id).copied()),
        }
    }

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(deployment::Deployment, Vec<service::ServiceMetadata>)> {
        self.deployments
            .iter()
            .find(|(_, d)| {
                d.semantic_eq_with_address_and_headers(deployment_address, additional_headers)
            })
            .map(|(dp_id, dp)| {
                (
                    dp.to_deployment(),
                    dp.services
                        .values()
                        .map(|s| {
                            s.to_service_metadata(
                                *dp_id,
                                dp.ty.as_ref().map(|ty| ty.protocol_type()),
                            )
                        })
                        .collect(),
                )
            })
    }

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<deployment::Deployment> {
        self.deployments
            .get(deployment_id)
            .map(|dp| dp.to_deployment())
    }

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(deployment::Deployment, Vec<service::ServiceMetadata>)> {
        self.deployments.get(deployment_id).map(|dp| {
            (
                dp.to_deployment(),
                dp.services
                    .values()
                    .map(|s| {
                        s.to_service_metadata(
                            *deployment_id,
                            dp.ty.as_ref().map(|ty| ty.protocol_type()),
                        )
                    })
                    .collect(),
            )
        })
    }

    fn get_deployments(
        &self,
    ) -> Vec<(
        deployment::Deployment,
        Vec<(String, identifiers::ServiceRevision)>,
    )> {
        self.deployments
            .values()
            .map(|dp| {
                (
                    dp.to_deployment(),
                    dp.services
                        .values()
                        .map(|s| (s.name.clone(), s.revision))
                        .collect(),
                )
            })
            .collect()
    }
}

impl InvocationTargetResolver for Schema {
    fn resolve_latest_invocation_target(
        &self,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<InvocationTargetMetadata> {
        self.resolve_latest_invocation_target_with_tag(
            service_name,
            handler_name,
            None,
            TagFallback::None,
        )
    }

    fn resolve_latest_invocation_target_with_tag(
        &self,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
        tag: Option<&str>,
        fallback: TagFallback,
    ) -> Option<InvocationTargetMetadata> {
        let ActiveServiceRevision {
            service_revision,
            deployment_id,
        } = self.active_service_revision(service_name.as_ref(), tag, fallback)?;
        self.invocation_target_metadata(deployment_id, service_revision, handler_name.as_ref())
    }

    fn resolve_any_invocation_target(
        &self,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<InvocationTargetMetadata> {
        let (service_name, handler_name) = (service_name.as_ref(), handler_name.as_ref());
        let (deployment_id, service_revision) = latest_with_handler(
            self.active_service_revisions
                .get(service_name)
                .map(|active| (active.deployment_id, &*active.service_revision)),
            handler_name,
        )
        .or_else(|| {
            latest_with_handler(
                self.tagged_service_revisions
                    .values()
                    .filter_map(|services| services.get(service_name))
                    .map(|active| (active.deployment_id, &*active.service_revision)),
                handler_name,
            )
        })
        .or_else(|| {
            latest_with_handler(
                self.deployments.values().filter_map(|deployment| {
                    Some((deployment.id, &**deployment.services.get(service_name)?))
                }),
                handler_name,
            )
        })?;
        self.invocation_target_metadata(&deployment_id, service_revision, handler_name)
    }

    fn resolve_invocation_attempt_options(
        &self,
        deployment_id: &DeploymentId,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<InvocationAttemptOptions> {
        let service_name = service_name.as_ref();
        let handler_name = handler_name.as_ref();

        let deployment = self.deployments.get(deployment_id)?;
        let service_revision = deployment.services.get(service_name)?;
        let handler = service_revision.handlers.get(handler_name)?;

        // Prefer the handler-level policy, falling back to the service-level one. Schemas written
        // before `state_preload_policy` existed have neither, so we derive the policy from the
        // deprecated `enable_lazy_state` flag (eager keys were never stored at that point).
        // TODO(v1.9): once `state_preload_policy` is mandatory, this becomes
        //  `handler.state_preload_policy.clone().or_else(|| service_revision.state_preload_policy.clone()).unwrap_or_default()`
        //  and the legacy fallback can go.
        let state_preload_policy = handler
            .state_preload_policy
            .clone()
            .or_else(|| service_revision.state_preload_policy.clone())
            .unwrap_or_else(|| {
                let lazy = handler
                    .enable_lazy_state
                    .or(service_revision.enable_lazy_state)
                    .unwrap_or(false);
                if lazy {
                    StatePreloadPolicy::lazy()
                } else {
                    StatePreloadPolicy::All
                }
            });

        Some(InvocationAttemptOptions {
            abort_timeout: handler.abort_timeout.or(service_revision.abort_timeout),
            inactivity_timeout: handler
                .inactivity_timeout
                .or(service_revision.inactivity_timeout),
            state_preload_policy,
            preemptable: handler
                .preemptable
                .or(service_revision.preemptable)
                .unwrap_or(true),
        })
    }

    fn resolve_latest_service_type(&self, service_name: impl AsRef<str>) -> Option<ServiceType> {
        self.resolve_service_type_with_tag(service_name, None, TagFallback::None)
    }

    fn resolve_service_type_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
        fallback: TagFallback,
    ) -> Option<ServiceType> {
        self.active_service_revision(service_name.as_ref(), tag, fallback)
            .map(|revision| revision.service_revision.ty)
    }

    fn resolve_any_service_type(&self, service_name: impl AsRef<str>) -> Option<ServiceType> {
        let service_name = service_name.as_ref();
        self.active_service_revisions
            .get(service_name)
            .or_else(|| {
                self.tagged_service_revisions
                    .values()
                    .find_map(|services| services.get(service_name))
            })
            .map(|revision| revision.service_revision.ty)
    }

    fn resolve_invocation_retry_policy(
        &self,
        revision: RetryPolicyRevision<'_>,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> (RetryIter<'static>, OnMaxAttempts) {
        let configuration = Configuration::pinned();
        let mut retry_policy = configuration.resolve_default_retry_policy();

        let Some(service_revision) = (match revision {
            RetryPolicyRevision::Pinned(deployment_id) => self
                .deployments
                .get(deployment_id)
                .and_then(|dp| dp.services.get(service_name.as_ref())),
            RetryPolicyRevision::Routed {
                deployment_tag,
                fallback,
            } => self
                .active_service_revision(service_name.as_ref(), deployment_tag, fallback)
                .map(|active| &active.service_revision),
        }) else {
            return (
                retry_policy.as_retry_policy().into_iter(),
                retry_policy.on_max_attempts,
            );
        };

        retry_policy.merge_with_service_revision_overrides(service_revision);

        let Some(handler) = service_revision.handlers.get(handler_name.as_ref()) else {
            return (
                retry_policy.as_retry_policy().into_iter(),
                retry_policy.on_max_attempts,
            );
        };

        retry_policy.merge_with_handler_overrides(handler);

        retry_policy.max_attempts = configuration.clamp_max_attempts(retry_policy.max_attempts);

        (
            retry_policy.as_retry_policy().into_iter(),
            retry_policy.on_max_attempts,
        )
    }
}

impl ServiceMetadataResolver for Schema {
    fn resolve_latest_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<service::ServiceMetadata> {
        self.resolve_latest_service_with_tag(service_name, None)
    }

    fn resolve_latest_service_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
    ) -> Option<service::ServiceMetadata> {
        self.active_service_revision(service_name.as_ref(), tag, TagFallback::None)
            .map(|revision| self.service_metadata(revision))
    }

    fn resolve_latest_service_openapi(
        &self,
        service_name: impl AsRef<str>,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<Value> {
        self.resolve_latest_service_openapi_with_tag(service_name, None, ingress_address)
    }

    fn resolve_latest_service_openapi_with_tag(
        &self,
        service_name: impl AsRef<str>,
        tag: Option<&str>,
        ingress_address: AdvertisedAddress<HttpIngressPort>,
    ) -> Option<Value> {
        self.active_service_revision(service_name.as_ref(), tag, TagFallback::None)
            .map(|revision| revision.service_revision.as_openapi_spec(ingress_address))
    }

    fn list_services(&self) -> Vec<service::ServiceMetadata> {
        self.active_service_revisions
            .values()
            .map(|revision| self.service_metadata(revision))
            .collect()
    }

    fn list_service_routes(&self) -> Vec<(Option<String>, service::ServiceMetadata)> {
        let untagged = self
            .active_service_revisions
            .values()
            .map(|revision| (None, self.service_metadata(revision)));
        let tagged = self
            .tagged_service_revisions
            .iter()
            .flat_map(|(tag, services)| {
                services
                    .values()
                    .map(|revision| (Some(tag.clone()), self.service_metadata(revision)))
            });
        untagged.chain(tagged).collect()
    }

    fn list_service_names(&self) -> Vec<String> {
        self.active_service_revisions
            .values()
            .map(|revision| revision.service_revision.name.clone())
            .collect()
    }
}

impl SubscriptionResolver for Schema {
    fn get_subscription(
        &self,
        id: SubscriptionId,
        redact_secrets: Redaction,
    ) -> Option<Subscription> {
        self.subscriptions
            .get(&id)
            .cloned()
            .map(|sub| sub.redact(redact_secrets))
    }

    fn list_subscriptions(
        &self,
        filters: &[ListSubscriptionFilter],
        redact_secrets: Redaction,
    ) -> Vec<Subscription> {
        self.subscriptions
            .values()
            .filter(|sub| {
                for f in filters {
                    if !f.matches(sub) {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .map(|sub| sub.redact(redact_secrets))
            .collect()
    }
}

impl KafkaClusterResolver for Schema {
    fn get_kafka_cluster(
        &self,
        cluster_name: &str,
        redact_secrets: Redaction,
    ) -> Option<KafkaCluster> {
        let cluster_from_schema_registry = self.kafka_clusters.get(cluster_name);

        let config = Configuration::pinned();
        let cluster_from_configuration = config.ingress.get_kafka_cluster(cluster_name);

        match (cluster_from_schema_registry, cluster_from_configuration) {
            (Some(c), None) => Some(c.clone()),
            (None, Some(c)) => Some(c.clone().into()),
            (Some(c), Some(_)) => {
                let mut cluster = c.clone();
                cluster
                    .info_mut()
                    .push(SchemaInfo::new(DUPLICATED_KAFKA_CLUSTER_INFO_MESSAGE));
                Some(cluster)
            }
            _ => None,
        }
        .map(|cluster| cluster.redact(redact_secrets))
    }

    fn get_kafka_cluster_and_subscriptions(
        &self,
        cluster_name: &str,
        redact_secrets: Redaction,
    ) -> Option<(KafkaCluster, Vec<Subscription>)> {
        let cluster = KafkaClusterResolver::get_kafka_cluster(self, cluster_name, redact_secrets)?;

        let subscriptions = self
            .subscriptions
            .values()
            .filter(|sub| {
                let KafkaSource { cluster, .. } = sub.source();
                cluster == cluster_name
            })
            .map(|sub| sub.clone().redact(redact_secrets))
            .collect();
        Some((cluster, subscriptions))
    }

    fn list_kafka_clusters(&self, redact_secrets: Redaction) -> Vec<KafkaCluster> {
        let config = Configuration::pinned();
        let config_clusters = &config.ingress.kafka_clusters;

        let schema_clusters = self.kafka_clusters.values().map(|cluster| {
            let mut cluster = cluster.clone();
            // Add duplicated info if there's any match with a cluster from the schema cluster
            if config_clusters.iter().any(|c| c.name == cluster.name()) {
                cluster
                    .info_mut()
                    .push(SchemaInfo::new(DUPLICATED_KAFKA_CLUSTER_INFO_MESSAGE));
            }
            cluster
        });

        let extra_config_clusters = config_clusters.iter().filter_map(|c| {
            if self.kafka_clusters.contains_key(&c.name) {
                // Filter out clusters with duplicate names: schema clusters take precedence over config clusters
                None
            } else {
                Some(KafkaCluster::from(c.clone()))
            }
        });

        schema_clusters
            .chain(extra_config_clusters)
            .map(|cluster| cluster.redact(redact_secrets))
            .collect()
    }
}

const REDACTION_VALUE: &str = "***";

impl KafkaCluster {
    fn redact(mut self, redact_secrets: Redaction) -> KafkaCluster {
        match redact_secrets {
            Redaction::Yes => {
                let redacted_properties = self.properties_mut();
                for (key, value) in redacted_properties.iter_mut() {
                    if is_sensitive_kafka_property(key) {
                        *value = REDACTION_VALUE.to_string();
                    }
                }
            }
            Redaction::No => {}
        };
        self
    }
}

impl Subscription {
    fn redact(mut self, redact_secrets: Redaction) -> Subscription {
        match redact_secrets {
            Redaction::Yes => {
                let redacted_properties = self.metadata_mut();
                for (key, value) in redacted_properties.iter_mut() {
                    if is_sensitive_kafka_property(key) {
                        *value = REDACTION_VALUE.to_string();
                    }
                }
            }
            Redaction::No => {}
        };
        self
    }
}

/// Checks if a Kafka property key is sensitive and should be redacted
/// Based on librdkafka CONFIGURATION.md
fn is_sensitive_kafka_property(key: &str) -> bool {
    let key_lower = key.to_lowercase();

    // Redact anything with password, secret, passphrase, or token in the name
    if key_lower.contains("password")
        || key_lower.contains("secret")
        || key_lower.contains("passphrase")
    {
        return true;
    }

    // Redact SASL credentials
    if key_lower.contains("sasl.username") {
        return true;
    }

    // Redact SASL JAAS config (contains credentials)
    if key_lower.contains("sasl.jaas.config") {
        return true;
    }

    // Redact OAuth/OIDC configs (may contain credentials)
    if key_lower.contains("sasl.oauthbearer.config") {
        return true;
    }

    // Redact OAuth token endpoints (may contain secrets in URL params)
    if key_lower.contains("token.endpoint.url") {
        return true;
    }

    // Redact SSL/TLS private keys (PEM format or file locations)
    if key_lower.contains("ssl.key.location") || key_lower.contains("ssl.key.pem") {
        return true;
    }

    // Redact keystore and truststore locations (can reveal filesystem structure)
    if key_lower.contains("keystore.location") || key_lower.contains("truststore.location") {
        return true;
    }

    // Redact OAuth assertion private keys (JWT signing)
    if key_lower.contains("sasl.oauthbearer.assertion.private.key") {
        return true;
    }

    false
}

impl Configuration {
    fn clamp_journal_retention(
        &self,
        requested: Option<Duration>,
    ) -> (Option<Duration>, /* got clamped */ bool) {
        clamp_max(
            requested,
            self.invocation.max_journal_retention.map(Duration::from),
        )
    }

    fn clamp_idempotency_retention(
        &self,
        requested: Option<Duration>,
    ) -> (Option<Duration>, /* got clamped */ bool) {
        clamp_max(
            requested,
            self.invocation
                .max_idempotency_retention
                .map(Duration::from),
        )
    }

    fn clamp_workflow_completion_retention(
        &self,
        requested: Option<Duration>,
    ) -> (Option<Duration>, /* got clamped */ bool) {
        clamp_max(
            requested,
            self.invocation
                .max_workflow_completion_retention
                .map(Duration::from),
        )
    }

    fn clamp_max_attempts(&self, requested: Option<NonZeroUsize>) -> Option<NonZeroUsize> {
        clamp_max(requested, self.invocation.max_retry_policy_max_attempts).0
    }
}

fn clamp_max<T: Ord>(
    requested: Option<T>,
    limit: Option<T>,
) -> (Option<T>, /* got clamped */ bool) {
    match (requested, limit) {
        (None, Some(_)) => (None, false),
        (None, None) => (None, false),
        (Some(requested_duration), None) => (Some(requested_duration), false),
        (Some(requested_duration), Some(global_limit)) if requested_duration > global_limit => {
            (Some(global_limit), true)
        }
        (Some(requested_duration), Some(_)) => (Some(requested_duration), false),
    }
}

type ComputedRetryPolicy = ServiceRetryPolicyMetadata;

impl ComputedRetryPolicy {
    fn merge_with_service_revision_overrides(&mut self, service_revision: &ServiceRevision) {
        if let Some(initial_interval) = service_revision.retry_policy_initial_interval {
            self.initial_interval = initial_interval;
        }
        if let Some(max_attempts) = service_revision.retry_policy_max_attempts {
            self.max_attempts = Some(max_attempts);
        }
        if let Some(max_interval) = service_revision.retry_policy_max_interval {
            self.max_interval = Some(max_interval);
        }
        if let Some(exponentiation_factor) = service_revision.retry_policy_exponentiation_factor {
            self.exponentiation_factor = exponentiation_factor;
        }
        if let Some(on_max_attempts) = service_revision.retry_policy_on_max_attempts {
            self.on_max_attempts = on_max_attempts;
        }
    }

    fn merge_with_handler_overrides(&mut self, handler: &Handler) {
        if let Some(initial_interval) = handler.retry_policy_initial_interval {
            self.initial_interval = initial_interval;
        }
        if let Some(max_attempts) = handler.retry_policy_max_attempts {
            self.max_attempts = Some(max_attempts);
        }
        if let Some(max_interval) = handler.retry_policy_max_interval {
            self.max_interval = Some(max_interval);
        }
        if let Some(exponentiation_factor) = handler.retry_policy_exponentiation_factor {
            self.exponentiation_factor = exponentiation_factor;
        }
        if let Some(on_max_attempts) = handler.retry_policy_on_max_attempts {
            self.on_max_attempts = on_max_attempts;
        }
    }

    pub(super) fn as_retry_policy(&self) -> RetryPolicy {
        if self.max_attempts == Some(NonZeroUsize::MIN) {
            // No retries!
            return RetryPolicy::None;
        }
        RetryPolicy::Exponential {
            initial_interval: self.initial_interval,
            factor: self.exponentiation_factor,
            max_attempts: self
                .max_attempts
                .map(|n| NonZeroUsize::new(n.get() - 1).expect("max_attempts > 1")),
            max_interval: self.max_interval,
        }
    }
}

impl Configuration {
    fn resolve_default_retry_policy(&self) -> ComputedRetryPolicy {
        let InvocationRetryPolicyOptions {
            initial_interval,
            exponentiation_factor,
            max_attempts,
            on_max_attempts,
            max_interval,
        } = &self.invocation.default_retry_policy;

        ComputedRetryPolicy {
            initial_interval: **initial_interval,
            exponentiation_factor: *exponentiation_factor,
            max_attempts: max_attempts.clone().into(),
            max_interval: Some(**max_interval),
            on_max_attempts: match on_max_attempts {
                crate::config::OnMaxAttempts::Pause => OnMaxAttempts::Pause,
                crate::config::OnMaxAttempts::Kill => OnMaxAttempts::Kill,
            },
        }
    }
}

// --- Mocks

#[cfg(feature = "test-util")]
mod test_util {

    use super::*;

    use super::service::ServiceMetadata;
    use super::service::ServiceMetadataResolver;
    use crate::identifiers::ServiceRevision;
    use crate::schema::service::HandlerMetadata;
    use restate_test_util::assert_eq;

    impl Schema {
        #[track_caller]
        pub fn assert_invocation_target(
            &self,
            service_name: &str,
            handler_name: &str,
        ) -> InvocationTargetMetadata {
            self.resolve_latest_invocation_target(service_name, handler_name)
                .unwrap_or_else(|| {
                    panic!("Invocation target for {service_name}/{handler_name} must exists")
                })
        }

        #[track_caller]
        pub fn assert_service_revision(&self, service_name: &str, revision: ServiceRevision) {
            assert_eq!(
                self.resolve_latest_service(service_name).unwrap().revision,
                revision
            );
        }

        #[track_caller]
        pub fn assert_service_deployment(&self, service_name: &str, deployment_id: DeploymentId) {
            assert_eq!(
                self.resolve_latest_service(service_name)
                    .unwrap()
                    .deployment_id,
                deployment_id
            );
        }

        #[track_caller]
        pub fn assert_service(&self, service_name: &str) -> ServiceMetadata {
            self.resolve_latest_service(service_name).unwrap()
        }

        #[track_caller]
        pub fn assert_handler(&self, service_name: &str, handler_name: &str) -> HandlerMetadata {
            self.resolve_latest_service(service_name)
                .unwrap()
                .handlers
                .get(handler_name)
                .cloned()
                .unwrap()
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    use crate::config::{
        ConfigurationBuilder, InvocationOptionsBuilder, InvocationRetryPolicyOptionsBuilder,
        MaxAttempts,
    };
    use googletest::prelude::*;

    #[test]
    fn retry_policy_correctly_inferred_for_max_attempts_eq_to_1() {
        let configuration = ConfigurationBuilder::default()
            .invocation(
                InvocationOptionsBuilder::default()
                    .default_retry_policy(
                        InvocationRetryPolicyOptionsBuilder::default()
                            .max_attempts(MaxAttempts::Bounded(NonZeroUsize::new(1).unwrap()))
                            .build()
                            .unwrap(),
                    )
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        // If no retry policy, number of attempts = 1 -> no retry
        let retry_policy = configuration
            .resolve_default_retry_policy()
            .as_retry_policy();
        assert_that!(retry_policy.iter().collect::<Vec<_>>(), len(eq(0)));
    }

    #[test]
    fn retry_policy_correctly_inferred_for_max_attempts_eq_to_2() {
        let configuration = ConfigurationBuilder::default()
            .invocation(
                InvocationOptionsBuilder::default()
                    .default_retry_policy(
                        InvocationRetryPolicyOptionsBuilder::default()
                            .max_attempts(MaxAttempts::Bounded(NonZeroUsize::new(2).unwrap()))
                            .build()
                            .unwrap(),
                    )
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        // If no retry policy, number of attempts = 2 -> 1 retry
        let retry_policy = configuration
            .resolve_default_retry_policy()
            .as_retry_policy();
        assert_that!(retry_policy.iter().collect::<Vec<_>>(), len(eq(1)));
    }

    #[test]
    fn retry_policy_correctly_inferred_for_max_attempts_eq_to_3() {
        let configuration = ConfigurationBuilder::default()
            .invocation(
                InvocationOptionsBuilder::default()
                    .default_retry_policy(
                        InvocationRetryPolicyOptionsBuilder::default()
                            .max_attempts(MaxAttempts::Bounded(NonZeroUsize::new(3).unwrap()))
                            .build()
                            .unwrap(),
                    )
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap();

        // If no retry policy, number of attempts = 3 -> 2 retry
        let retry_policy = configuration
            .resolve_default_retry_policy()
            .as_retry_policy();
        assert_that!(retry_policy.iter().collect::<Vec<_>>(), len(eq(2)));
    }
}
