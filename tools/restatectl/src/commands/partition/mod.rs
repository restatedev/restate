// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod drop_stale_stores;
mod drop_store;
mod epoch_metadata;
mod gen_metadata;
mod leadership;
pub mod list;
mod migrations;
mod placement;

use cling::prelude::*;

#[derive(Run, Subcommand, Clone)]
pub enum Partitions {
    /// Print the partitions and their respective processors' status
    #[clap(alias = "status")]
    List(list::ListPartitionsOpts),
    /// Prints a generated partition table in JSON format
    GenerateMetadata(gen_metadata::GeneratePartitionTableOpts),
    /// Control partition processor placement
    #[clap(subcommand)]
    Placement(placement::Placement),
    /// Control partition leadership
    #[clap(subcommand)]
    Leadership(leadership::Leadership),
    /// Delete a node's local copy of a partition
    DropStore(drop_store::DropStoreOpts),
    /// Delete the local copies of partitions that nodes keep although they are no longer replicas
    DropStaleStores(drop_stale_stores::DropStaleStoresOpts),
    /// Show how the partition stores' migration jobs progress: the backfills of indexes and
    /// statistics, and one-time migrations
    #[command(hide = !crate::preview::enabled())]
    Migrations(migrations::MigrationsOpts),
    /// Show what the partition stores' registries hold: their indexes, statistics and
    /// migrations, and their status on each replica
    #[command(hide = !crate::preview::enabled())]
    Registry(migrations::RegistryOpts),
}
