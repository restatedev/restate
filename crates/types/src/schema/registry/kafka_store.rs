// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use async_trait::async_trait;
use http::Uri;

use crate::identifiers::SubscriptionId;
use crate::schema::Redaction;
use crate::schema::kafka::{KafkaCluster, KafkaClusterName, KafkaClusterResolver};
use crate::schema::metadata::updater::{
    AllowOrphanSubscriptions, SchemaError, SchemaUpdater, SinkHandler,
};
use crate::schema::registry::{MetadataService, SchemaRegistryError};
use crate::schema::subscriptions::{ListSubscriptionFilter, Subscription, SubscriptionResolver};

type Result<T> = std::result::Result<T, SchemaRegistryError>;

/// Where the Admin API reads and changes Kafka clusters and the subscriptions to their topics.
///
/// Secrets in what it returns are redacted.
#[async_trait]
pub trait KafkaStore: Send + Sync {
    /// `sink_handler` is what [`DeploymentStore::find_sink_handler`] returns for the `sink`.
    ///
    /// [`DeploymentStore::find_sink_handler`]: crate::schema::registry::DeploymentStore::find_sink_handler
    async fn create_subscription(
        &self,
        id: Option<SubscriptionId>,
        source: Uri,
        sink: Uri,
        options: Option<HashMap<String, String>>,
        sink_handler: SinkHandler,
    ) -> Result<Subscription>;

    async fn delete_subscription(&self, subscription_id: SubscriptionId) -> Result<()>;

    fn get_subscription(&self, subscription_id: SubscriptionId) -> Option<Subscription>;

    fn list_subscriptions(&self, filters: &[ListSubscriptionFilter]) -> Vec<Subscription>;

    async fn create_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster>;

    async fn update_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster>;

    async fn delete_cluster(
        &self,
        name: KafkaClusterName,
        allow_orphan_subscriptions: AllowOrphanSubscriptions,
    ) -> Result<()>;

    fn get_cluster(&self, cluster_name: &str) -> Option<KafkaCluster>;

    fn get_cluster_and_subscriptions(
        &self,
        cluster_name: &str,
    ) -> Option<(KafkaCluster, Vec<Subscription>)>;

    fn list_clusters(&self) -> Vec<KafkaCluster>;
}

/// Keeps Kafka clusters and subscriptions in the metadata store, as part of the
/// [`Schema`](crate::schema::Schema).
pub struct MetadataKafka<M>(pub M);

#[async_trait]
impl<M: MetadataService + Send + Sync> KafkaStore for MetadataKafka<M> {
    async fn create_subscription(
        &self,
        id: Option<SubscriptionId>,
        source: Uri,
        sink: Uri,
        options: Option<HashMap<String, String>>,
        sink_handler: SinkHandler,
    ) -> Result<Subscription> {
        let (subscription_id, schema) = self
            .0
            .update(|schema| {
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.add_subscription(
                        id,
                        source.clone(),
                        sink.clone(),
                        options.clone(),
                        sink_handler,
                    )
                })
                .map_err(Into::into)
            })
            .await?;

        let subscription = schema
            .get_subscription(subscription_id, Redaction::Yes)
            .expect("subscription was just added");

        Ok(subscription)
    }

    async fn delete_subscription(&self, subscription_id: SubscriptionId) -> Result<()> {
        self.0
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        if updater.remove_subscription(subscription_id) {
                            Ok(())
                        } else {
                            Err(SchemaError::NotFound(format!(
                                "subscription with id '{subscription_id}'"
                            )))
                        }
                    })?,
                ))
            })
            .await?;

        Ok(())
    }

    fn get_subscription(&self, subscription_id: SubscriptionId) -> Option<Subscription> {
        self.0
            .get()
            .get_subscription(subscription_id, Redaction::Yes)
    }

    fn list_subscriptions(&self, filters: &[ListSubscriptionFilter]) -> Vec<Subscription> {
        self.0.get().list_subscriptions(filters, Redaction::Yes)
    }

    async fn create_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster> {
        let (kafka_cluster_name, schema) = self
            .0
            .update(|schema| {
                SchemaUpdater::update_and_return(schema, |updater| {
                    updater.add_kafka_cluster(name.clone(), properties.clone())
                })
                .map_err(Into::into)
            })
            .await?;

        let kafka_cluster = schema
            .get_kafka_cluster(kafka_cluster_name.as_str(), Redaction::Yes)
            .expect("kafka cluster was just added");

        Ok(kafka_cluster)
    }

    async fn update_cluster(
        &self,
        name: KafkaClusterName,
        properties: HashMap<String, String>,
    ) -> Result<KafkaCluster> {
        let (_, schema) = self
            .0
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        updater.update_kafka_cluster(name.as_str(), properties.clone())
                    })?,
                ))
            })
            .await?;

        Ok(schema
            .get_kafka_cluster(name.as_str(), Redaction::Yes)
            .expect("kafka cluster was just added"))
    }

    async fn delete_cluster(
        &self,
        name: KafkaClusterName,
        allow_orphan_subscriptions: AllowOrphanSubscriptions,
    ) -> Result<()> {
        self.0
            .update(|schema| {
                Ok((
                    (),
                    SchemaUpdater::update(schema, |updater| {
                        if updater
                            .remove_kafka_cluster(name.as_str(), allow_orphan_subscriptions)?
                        {
                            Ok(())
                        } else {
                            Err(SchemaError::NotFound(format!(
                                "kafka cluster named '{name}'"
                            )))
                        }
                    })?,
                ))
            })
            .await?;

        Ok(())
    }

    fn get_cluster(&self, cluster_name: &str) -> Option<KafkaCluster> {
        self.0.get().get_kafka_cluster(cluster_name, Redaction::Yes)
    }

    fn get_cluster_and_subscriptions(
        &self,
        cluster_name: &str,
    ) -> Option<(KafkaCluster, Vec<Subscription>)> {
        self.0
            .get()
            .get_kafka_cluster_and_subscriptions(cluster_name, Redaction::Yes)
    }

    fn list_clusters(&self) -> Vec<KafkaCluster> {
        self.0.get().list_kafka_clusters(Redaction::Yes)
    }
}
