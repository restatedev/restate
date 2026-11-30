// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The cluster table `partition_features`: the features of each partition
//! replica on a worker node, and of each partition's latest snapshot.
//!
//! Each worker answers with the default engine's scanner
//! ([`restate_storage_query_datafusion::partition_features`]), which the node
//! registers for both engines, so both show the same rows.

use std::sync::Arc;

use datafusion::catalog::TableProvider;

use restate_core::Metadata;
use restate_storage_query_api::tables::partition_features::PartitionFeatures;

use crate::node_fan_out::NodeFanOutTableProvider;
use crate::source_registry::SourceRegistry;

crate::tables::table_adapter!(pub PartitionFeaturesTable, PartitionFeatures);

impl PartitionFeaturesTable {
    /// The `partition_features` fan-out table over the worker nodes. A worker's
    /// scanner must be registered in `sources` before this provider is created.
    pub(crate) fn create_provider(
        metadata: Metadata,
        sources: SourceRegistry,
    ) -> Arc<dyn TableProvider> {
        Arc::new(NodeFanOutTableProvider::declared::<Self>(
            metadata, sources, None,
        ))
    }
}
