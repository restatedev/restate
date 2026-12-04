// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Brings back the cluster-wide metadata of a cluster that was restored from partition
//! snapshots.
//!
//! Such a cluster starts without the schema and the rule book of the cluster it was restored
//! from. Every partition store carries a copy of both, as of its snapshot. A partition whose
//! copy is newer than the cluster's writes it to the metadata store, so that the newest copy
//! among all partitions wins. Leaders then pass it on to the partitions with an older copy, as
//! they do with any update.
//!
//! The schema that a partition carries has no JSON schemas for the handlers' inputs and
//! outputs. They come back when the deployments are registered again.

use std::sync::Arc;

use anyhow::Context;
use tracing::info;

use restate_core::{Metadata, MetadataWriter};
use restate_limiter::RuleBook;
use restate_limiter::rule_book::RuleBookObserver;
use restate_metadata_store::ReadModifyWriteError;
use restate_partition_store::PartitionStore;
use restate_storage_api::fsm_table::ReadFsmTable;
use restate_types::Versioned;
use restate_types::metadata_store::keys::RULE_BOOK_KEY;
use restate_types::schema::{Schema, SchemaUnindexed};

use crate::rule_book_cache::RuleBookCacheHandle;

/// The cluster already has the same version or a newer one.
#[derive(Debug, thiserror::Error)]
#[error("not newer")]
struct NotNewer;

/// Writes the schema and the rule book of `partition_store` to the metadata store, each if
/// it's newer than the cluster's. Doesn't access the metadata store if this node already knows
/// that they aren't.
pub(crate) async fn restore_cluster_metadata(
    partition_store: &mut PartitionStore,
    metadata_writer: &MetadataWriter,
    rule_book_cache: &RuleBookCacheHandle,
) -> anyhow::Result<()> {
    let partition_id = partition_store.partition_id();

    if let Some(schema) = partition_store.get_schema().await?
        && schema.version() > Metadata::with_current(|m| m.schema().version())
    {
        schema
            .verify()
            .context("the schema of the restored partition can't be used")?;
        let version = schema.version();
        let schema = Schema::from(SchemaUnindexed::from(schema));
        let result = metadata_writer
            .global_metadata()
            .read_modify_write(|current: Option<Arc<Schema>>| {
                if current.is_some_and(|current| current.version() >= version) {
                    Err(NotNewer)
                } else {
                    Ok(schema.clone())
                }
            })
            .await;
        match result {
            Ok(_) => info!(
                %partition_id,
                %version,
                "Restored the cluster's schema from the partition's copy"
            ),
            Err(ReadModifyWriteError::FailedOperation(NotNewer)) => {}
            Err(err) => return Err(err).context("failed to restore the cluster's schema"),
        }
    }

    // The cache never holds a rule book that the metadata store doesn't have: restored
    // partitions pass theirs to it only after this function.
    if let Some(rule_book) = partition_store.get_rule_book().await?
        && rule_book.version() > rule_book_cache.get().version()
    {
        let version = rule_book.version();
        let result = metadata_writer
            .raw_metadata_store_client()
            .read_modify_write(RULE_BOOK_KEY.clone(), |current: Option<RuleBook>| {
                if current.is_some_and(|current| current.version() >= version) {
                    Err(NotNewer)
                } else {
                    Ok(rule_book.clone())
                }
            })
            .await;
        match result {
            Ok(_) => info!(
                %partition_id,
                %version,
                "Restored the cluster's rule book from the partition's copy"
            ),
            Err(ReadModifyWriteError::FailedOperation(NotNewer)) => {}
            Err(err) => return Err(err).context("failed to restore the cluster's rule book"),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use restate_core::{Metadata, TestCoreEnv};
    use restate_limiter::{Precondition, RuleBook, RuleChange, RuleUpsert, UserLimits};
    use restate_partition_store::{PartitionStore, PartitionStoreManager};
    use restate_rocksdb::RocksDbManager;
    use restate_storage_api::Transaction;
    use restate_storage_api::fsm_table::WriteFsmTable;
    use restate_types::identifiers::PartitionId;
    use restate_types::metadata_store::keys::RULE_BOOK_KEY;
    use restate_types::partitions::Partition;
    use restate_types::schema::{Schema, SchemaUnindexedLite};
    use restate_types::sharding::KeyRange;
    use restate_types::{Version, Versioned};

    use super::restore_cluster_metadata;
    use crate::rule_book_cache::RuleBookCacheHandle;

    fn schema(version: u32) -> Schema {
        let mut schema = Schema::default();
        while schema.version() < Version::from(version) {
            schema.touch();
        }
        schema
    }

    /// A rule book that was changed `version` times.
    fn rule_book(version: u32) -> RuleBook {
        let mut book = RuleBook::default();
        for limit in 1..=version {
            book.apply_change(
                "*".parse().unwrap(),
                RuleChange::Upsert(RuleUpsert {
                    limits: UserLimits::new(NonZeroU32::new(limit)),
                    description: None,
                    disabled: false,
                    precondition: Precondition::None,
                }),
            )
            .unwrap();
        }
        book
    }

    async fn store_copies(
        store: &mut PartitionStore,
        schema: &Schema,
        rule_book: &RuleBook,
    ) -> anyhow::Result<()> {
        let mut txn = store.transaction();
        txn.put_schema(&SchemaUnindexedLite::clone_from_schema(schema))?;
        txn.put_rule_book(rule_book)?;
        txn.commit().await?;
        Ok(())
    }

    /// A partition's copies of the schema and the rule book replace the cluster's exactly when
    /// they are newer.
    #[restate_core::test]
    async fn newer_copies_replace_the_clusters_metadata() -> anyhow::Result<()> {
        let env = TestCoreEnv::create_with_single_node(1, 1).await;
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await?;
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await?;
        let cache = RuleBookCacheHandle::detached();
        let cluster_versions = async || {
            anyhow::Ok((
                Metadata::with_current(|m| m.schema().version()),
                env.metadata_store_client
                    .get::<RuleBook>(RULE_BOOK_KEY.clone())
                    .await?
                    .map(|book| book.version()),
            ))
        };

        // a partition without copies leaves the cluster's metadata alone
        restore_cluster_metadata(&mut store, &env.metadata_writer, &cache).await?;
        assert_eq!(cluster_versions().await?, (Version::INVALID, None));

        // the cluster has neither a schema nor a rule book: the partition's are written
        let (restored_schema, restored_book) = (schema(3), rule_book(2));
        store_copies(&mut store, &restored_schema, &restored_book).await?;
        restore_cluster_metadata(&mut store, &env.metadata_writer, &cache).await?;
        assert_eq!(
            cluster_versions().await?,
            (Version::from(3), Some(restored_book.version()))
        );

        // a partition with older copies doesn't bring them back
        store_copies(&mut store, &schema(2), &rule_book(1)).await?;
        restore_cluster_metadata(&mut store, &env.metadata_writer, &cache).await?;
        assert_eq!(
            cluster_versions().await?,
            (Version::from(3), Some(restored_book.version()))
        );

        // one with newer copies does
        let newest_book = rule_book(5);
        store_copies(&mut store, &schema(7), &newest_book).await?;
        restore_cluster_metadata(&mut store, &env.metadata_writer, &cache).await?;
        assert_eq!(
            cluster_versions().await?,
            (Version::from(7), Some(newest_book.version()))
        );
        Ok(())
    }
}
