// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::*;

use std::collections::HashMap;

use serde_with::serde_as;

use super::lite::DeploymentLite;

// TODO(v1.10): Remove schema serde support

/// The schema information
#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Schema {
    // Registered deployments
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deployments_v2: Option<Vec<Deployment>>,

    /// This gets bumped on each update.
    version: Version,
    // flexbuffers only supports string-keyed maps :-( --> so we store it as vector of kv pairs
    #[serde_as(as = "serde_with::Seq<(_, _)>")]
    subscriptions: HashMap<SubscriptionId, Subscription>,

    // Kafka clusters
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[serde_as(as = "restate_serde_util::MapAsVec")]
    kafka_clusters: HashMap<String, KafkaCluster>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    override_active_service_revisions: HashMap<String, DeploymentId>,
}

impl restate_serde_util::MapAsVecItem for KafkaCluster {
    type Key = String;

    fn key(&self) -> Self::Key {
        self.name.to_string()
    }
}

impl From<SchemaUnindexed> for Schema {
    fn from(
        SchemaUnindexed {
            version,
            deployments,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
            bilrost_encoded: _,
        }: SchemaUnindexed,
    ) -> Self {
        Self {
            deployments_v2: Some(deployments.into_values().collect()),
            version,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
        }
    }
}

impl TryFrom<Schema> for SchemaUnindexed {
    type Error = &'static str;

    fn try_from(
        Schema {
            deployments_v2,
            version,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
        }: Schema,
    ) -> Result<Self, Self::Error> {
        let Some(deployments_v2) = deployments_v2 else {
            return Err("Missing required field `deployment_v2`");
        };

        let schema = SchemaUnindexed {
            version,
            deployments: deployments_v2
                .into_iter()
                .map(|deployment| (deployment.id, deployment))
                .collect(),
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
            bilrost_encoded: false,
        };

        Ok(schema)
    }
}

/// Mirror of [`Schema`] for [`SchemaUnindexedLite`].
#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SchemaLite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deployments_v2: Option<Vec<DeploymentLite>>,
    version: Version,
    #[serde_as(as = "serde_with::Seq<(_, _)>")]
    subscriptions: HashMap<SubscriptionId, Subscription>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[serde_as(as = "restate_serde_util::MapAsVec")]
    kafka_clusters: HashMap<String, KafkaCluster>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    override_active_service_revisions: HashMap<String, DeploymentId>,
}

impl From<SchemaUnindexedLite> for SchemaLite {
    fn from(
        SchemaUnindexedLite {
            version,
            deployments,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
            bilrost_encoded: _,
        }: SchemaUnindexedLite,
    ) -> Self {
        Self {
            deployments_v2: Some(deployments.into_values().collect()),
            version,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
        }
    }
}

impl TryFrom<SchemaLite> for SchemaUnindexedLite {
    type Error = &'static str;

    fn try_from(
        SchemaLite {
            deployments_v2,
            version,
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
        }: SchemaLite,
    ) -> Result<Self, Self::Error> {
        let Some(deployments_v2) = deployments_v2 else {
            return Err("Missing required field `deployment_v2`");
        };

        let schema = SchemaUnindexedLite {
            version,
            deployments: deployments_v2
                .into_iter()
                .map(|deployment| (deployment.id, deployment))
                .collect(),
            subscriptions,
            kafka_clusters,
            override_active_service_revisions,
            bilrost_encoded: false,
        };

        Ok(schema)
    }
}
