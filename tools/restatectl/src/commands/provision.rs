// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;

use clap::Parser;
use cling::{Collect, Run};
use itertools::Itertools;
use tonic::Code;

use restate_cli_util::_comfy_table::{Cell, Table};

use restate_cli_util::ui::console::{StyledTable, confirm_or_exit};
use restate_cli_util::{CliContext, c_error, c_println, c_tip, c_warn};
use restate_core::protobuf::node_ctl_svc::{
    ClusterFeature as ProtoClusterFeature, ClusterRestoreRequest, ProvisionClusterRequest,
    new_node_ctl_client,
};
use restate_types::logs::metadata::{ProviderConfiguration, ProviderKind};
use restate_types::nodes_config::ClusterFeature;
use restate_types::replication::ReplicationProperty;

use crate::commands::config::cluster_config_string;
use crate::connection::ConnectionInfo;
use crate::util::grpc_channel;

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "provision_cluster")]
pub struct ProvisionOpts {
    /// Number of partitions
    #[clap(short, long)]
    num_partitions: Option<u16>,

    /// Replication property of logs and partitions.
    ///
    /// (mutually exclusive with `log-replication` and/or `partition-replication`)
    #[clap(short, long, group = "sep1", group = "sep2")]
    replication: Option<ReplicationProperty>,

    /// Replication property of bifrost logs if using replicated log provider
    #[clap(long, group = "sep1")]
    log_replication: Option<ReplicationProperty>,

    /// Partition replication. If unset, uses
    /// the default `admin.default-partition-replication`
    #[clap(long, group = "sep2")]
    partition_replication: Option<ReplicationProperty>,

    /// Default log provider kind
    #[clap(long)]
    log_provider: Option<ProviderKind>,

    /// The nodeset size used for replicated log, this is an advanced feature.
    /// It's recommended to leave it unset (defaults to 0)
    #[clap(long)]
    log_default_nodeset_size: Option<u16>,

    /// Cluster-wide features to disable. All available features are enabled by
    /// default at provision time; pass this flag to explicitly opt out of one or
    /// more of them. Can only be set at provision time.
    ///
    /// Accepts comma-separated values or repeated flags
    /// (e.g. `--disable-feature a,b` or `--disable-feature a --disable-feature b`).
    #[clap(long = "disable-feature", value_delimiter = ',', num_args = 1..)]
    disable_features: Vec<ClusterFeature>,

    /// Restore the cluster from the partition snapshots of another cluster.
    ///
    /// Takes the snapshot repository of the cluster to restore from, in the form of
    /// `worker.snapshots.destination`. The new cluster gets the partitions found there, each
    /// starting from its newest snapshot. Work that the other cluster did after its snapshots
    /// is lost. The new cluster needs a snapshot destination of its own.
    #[clap(
        long,
        value_name = "URL",
        requires = "source_features",
        conflicts_with_all = ["num_partitions", "disable_features"]
    )]
    restore_from: Option<String>,

    /// The cluster features that the cluster to restore from had enabled.
    ///
    /// Snapshots don't record them, and the restored cluster must route requests to
    /// partitions in the same way. `restatectl metadata get --key nodes_config` shows them as
    /// `features` on a running cluster.
    /// Accepts comma-separated feature names, or `none`.
    #[clap(
        long,
        value_name = "FEATURES",
        requires = "restore_from",
        value_delimiter = ',',
        num_args = 1..,
        value_parser = parse_source_feature
    )]
    source_features: Vec<Option<ClusterFeature>>,
}

/// Parses a cluster feature by its name, or `none` for no feature.
fn parse_source_feature(value: &str) -> Result<Option<ClusterFeature>, String> {
    if value == "none" {
        return Ok(None);
    }
    match value.parse() {
        Ok(feature) if feature != ClusterFeature::Unknown => Ok(Some(feature)),
        _ => Err(format!(
            "unknown cluster feature; expected 'none' or any of: {}",
            ClusterFeature::names().join(", ")
        )),
    }
}

async fn provision_cluster(
    connection: &ConnectionInfo,
    provision_opts: &ProvisionOpts,
) -> anyhow::Result<()> {
    let address = match connection.address.len().cmp(&1) {
        Ordering::Greater => {
            let address = &connection.address[0];
            c_println!(
                "Cluster provisioning must be performed on a single node. Using {address} for provisioning.",
            );
            address
        }
        Ordering::Equal => &connection.address[0],
        Ordering::Less => {
            anyhow::bail!("At least one address must be specified to provision");
        }
    };

    let channel = grpc_channel(address.clone());

    let mut client = new_node_ctl_client(channel, &CliContext::get().network);

    let partition_replication = provision_opts
        .partition_replication
        .clone()
        .or_else(|| provision_opts.replication.clone())
        .map(Into::into);

    let log_replication = provision_opts
        .log_replication
        .clone()
        .or_else(|| provision_opts.replication.clone())
        .map(Into::into);

    let disabled_features: Vec<i32> = provision_opts
        .disable_features
        .iter()
        .copied()
        .map(|f| ProtoClusterFeature::from(f) as i32)
        .collect();

    let restore = provision_opts
        .restore_from
        .as_ref()
        .map(|source| ClusterRestoreRequest {
            source: source.clone(),
            features: provision_opts
                .source_features
                .iter()
                .flatten()
                .map(|feature| ProtoClusterFeature::from(*feature) as i32)
                .collect(),
        });

    let request = ProvisionClusterRequest {
        dry_run: true,
        num_partitions: provision_opts.num_partitions.map(u32::from),
        partition_replication,
        log_provider: provision_opts
            .log_provider
            .map(|provider| provider.to_string()),
        log_replication,
        target_nodeset_size: provision_opts.log_default_nodeset_size.map(Into::into),
        disabled_features: disabled_features.clone(),
        restore: restore.clone(),
    };

    let response = match client.provision_cluster(request).await {
        Ok(response) => response.into_inner(),
        Err(err) => {
            c_error!(
                "Failed to provision cluster during dry run: {}",
                err.message()
            );
            return Ok(());
        }
    };

    debug_assert!(response.dry_run, "Provision with dry run");
    let enabled_features = response.enabled_features.clone();
    let cluster_configuration_to_provision = response
        .cluster_configuration
        .expect("Provision response should carry a cluster configuration");

    c_println!(
        "{}",
        cluster_config_string(&cluster_configuration_to_provision)?
    );

    if !enabled_features.is_empty() {
        c_println!("Features to enable:");
        for raw in &enabled_features {
            match ProtoClusterFeature::try_from(*raw) {
                Ok(ProtoClusterFeature::Unknown) | Err(_) => {
                    c_println!("  - Unknown feature ({raw})")
                }
                Ok(proto_feature) => {
                    let feature = ClusterFeature::from(proto_feature);
                    c_println!("  - {feature}");
                }
            }
        }
    }

    if !provision_opts.disable_features.is_empty() {
        c_println!("Features explicitly disabled:");
        for f in &provision_opts.disable_features {
            c_println!("  - {f}");
        }
    }

    if let Some(restore) = &response.restore {
        c_println!(
            "Partitions to restore from the snapshots of cluster '{}' in {}:",
            restore.cluster_name,
            restore.source
        );
        let mut table = Table::new_styled();
        table.set_styled_header(vec!["PARTITION", "SNAPSHOT", "LSN", "CREATED-AT"]);
        for partition in &restore.partitions {
            table.add_row(vec![
                Cell::new(partition.partition_id),
                Cell::new(&partition.snapshot_id),
                Cell::new(partition.min_applied_lsn),
                Cell::new(&partition.created_at),
            ]);
        }
        c_println!("{}", table);
        c_warn!(
            "Everything that cluster '{}' did after these snapshots is lost in the restored \
             cluster: later invocations and state changes, messages between partitions that \
             were under way, and requests from Kafka or the ingestion API that it had \
             consumed.\nThe restored cluster continues the invocations in the snapshots: it \
             calls the registered deployments and consumes the Kafka subscriptions of cluster \
             '{}'. Don't let it reach them unless it replaces that cluster.",
            restore.cluster_name,
            restore.cluster_name
        );
    }

    if let Some(default_provider) = &cluster_configuration_to_provision.bifrost_provider {
        let default_provider = ProviderConfiguration::try_from(default_provider.clone())?;

        match default_provider {
            ProviderConfiguration::InMemory => {
                c_warn!(
                    "You are about to provision a cluster with a Bifrost provider that only supports a single node cluster."
                );
            }
            ProviderConfiguration::Local => {
                c_warn!(
                    "You are about to provision a cluster with a Bifrost provider that only supports a single node cluster."
                );
            }
            ProviderConfiguration::Replicated(_) => {
                // nothing to do
            }
        }
    }

    confirm_or_exit("Provision cluster with this configuration?")?;

    let (num_partitions, partition_replication, bifrost_provider) =
        cluster_configuration_to_provision.into_inner();
    let (log_provider, log_replication, target_nodeset_size) =
        bifrost_provider.map_or((None, None, None), |bifrost| {
            let (log_provider, log_replication, target_nodeset_size) = bifrost.into_inner();
            (
                Some(log_provider),
                log_replication,
                Some(target_nodeset_size),
            )
        });

    let restoring = restore.is_some();
    let request = ProvisionClusterRequest {
        dry_run: false,
        // a restored cluster gets its partitions from the snapshot repository
        num_partitions: restore.is_none().then_some(num_partitions),
        partition_replication,
        log_provider,
        log_replication,
        target_nodeset_size,
        disabled_features,
        restore,
    };

    match client.provision_cluster(request).await {
        Ok(response) => {
            let response = response.into_inner();
            debug_assert!(!response.dry_run, "Provision w/o dry run");

            c_println!("✅ Cluster has been successfully provisioned.");
            if restoring {
                c_tip!(
                    "Its nodes download the snapshots of their partitions now. See how far they \
                     are with: restatectl --preview status"
                );
            }
        }
        Err(err) => {
            if err.code() == Code::AlreadyExists {
                c_println!("🤷 Cluster has been provisioned by somebody else.");
            } else {
                c_error!("Failed to provision cluster: {}", err.message());
            }
        }
    };

    Ok(())
}
