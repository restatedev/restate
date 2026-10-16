// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;

use cling::prelude::*;
use tokio::task::JoinSet;
use tonic::transport::Channel;
use tonic::{Code, Status};

use restate_cli_util::_comfy_table::Table;
use restate_cli_util::ui::console::{StyledTable, confirm_or_exit};
use restate_cli_util::{CliContext, c_error, c_println, c_success};
use restate_core::network::net_util::{DNSResolution, create_tonic_channel};
use restate_core::protobuf::node_ctl_svc::node_ctl_svc_client::NodeCtlSvcClient;
use restate_core::protobuf::node_ctl_svc::{UpdateConfigOverridesRequest, new_node_ctl_client};
use restate_types::net::address::{AdvertisedAddress, ControlPort};
use restate_types::{NodeId, PlainNodeId};

use crate::connection::ConnectionInfo;

#[derive(Run, Subcommand, Clone)]
pub enum Overrides {
    /// Show the runtime configuration overrides of nodes
    Show(ShowOpts),
    /// Override configuration options of nodes at runtime
    ///
    /// Keys follow the structure of the configuration file, joined by dots. Values take the same
    /// syntax as `RESTATE_*` environment variables, e.g. `10m`, `512MiB`, `1000`, `true` or
    /// `[a, b]`. Each node validates its resulting configuration before applying it.
    Set(SetOpts),
    /// Remove runtime configuration overrides of nodes
    ///
    /// The options fall back to the configuration file, environment variables or command line
    /// options. Removing a section, e.g. `worker.invoker`, removes all overrides under it.
    Unset(UnsetOpts),
    /// Remove all runtime configuration overrides of nodes
    Reset(ResetOpts),
}

#[derive(Args, Clone, Debug)]
struct NodeSelection {
    /// Target specific nodes by node ID (e.g. N1,N2). Defaults to all nodes in the cluster, or to
    /// the node at `--single-address`.
    #[arg(long, visible_alias = "node", value_delimiter = ',')]
    nodes: Vec<PlainNodeId>,
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "show")]
pub struct ShowOpts {
    #[clap(flatten)]
    nodes: NodeSelection,
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "set")]
pub struct SetOpts {
    /// One or more `KEY=VALUE` pairs, e.g. `worker.invoker.inactivity-timeout=10m`
    #[arg(required = true, value_name = "KEY=VALUE", value_parser = parse_key_value)]
    options: Vec<(String, String)>,
    #[clap(flatten)]
    nodes: NodeSelection,
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "unset")]
pub struct UnsetOpts {
    /// One or more configuration keys, e.g. `worker.invoker.inactivity-timeout`
    #[arg(required = true, value_name = "KEY")]
    keys: Vec<String>,
    #[clap(flatten)]
    nodes: NodeSelection,
}

#[derive(Run, Parser, Collect, Clone, Debug)]
#[cling(run = "reset")]
pub struct ResetOpts {
    #[clap(flatten)]
    nodes: NodeSelection,
}

fn parse_key_value(option: &str) -> Result<(String, String), String> {
    option
        .split_once('=')
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .ok_or_else(|| format!("invalid option '{option}': expected KEY=VALUE"))
}

async fn show(connection: &ConnectionInfo, opts: &ShowOpts) -> anyhow::Result<()> {
    let targets = targets(connection, &opts.nodes).await?;
    let results = on_nodes(targets, |mut client| async move {
        Ok(client
            .get_config_overrides(())
            .await?
            .into_inner()
            .overrides)
    })
    .await;
    finish(print_overrides(results, false))
}

async fn set(connection: &ConnectionInfo, opts: &SetOpts) -> anyhow::Result<()> {
    let options: Vec<_> = opts
        .options
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    let request = UpdateConfigOverridesRequest {
        set: opts.options.iter().cloned().collect(),
        unset: Vec::new(),
    };
    update(
        connection,
        &opts.nodes,
        &format!("Set {}", options.join(", ")),
        request,
    )
    .await
}

async fn unset(connection: &ConnectionInfo, opts: &UnsetOpts) -> anyhow::Result<()> {
    let request = UpdateConfigOverridesRequest {
        set: HashMap::new(),
        unset: opts.keys.clone(),
    };
    let change = format!("Remove the overrides of {}", opts.keys.join(", "));
    update(connection, &opts.nodes, &change, request).await
}

async fn update(
    connection: &ConnectionInfo,
    nodes: &NodeSelection,
    change: &str,
    request: UpdateConfigOverridesRequest,
) -> anyhow::Result<()> {
    let targets = targets(connection, nodes).await?;
    confirm_change(&targets, change)?;
    let results = on_nodes(targets, move |mut client| {
        let request = request.clone();
        async move {
            Ok(client
                .update_config_overrides(request)
                .await?
                .into_inner()
                .overrides)
        }
    })
    .await;
    finish(print_overrides(results, true))
}

async fn reset(connection: &ConnectionInfo, opts: &ResetOpts) -> anyhow::Result<()> {
    let targets = targets(connection, &opts.nodes).await?;
    confirm_change(&targets, "Remove all runtime configuration overrides")?;
    let results = on_nodes(targets, |mut client| async move {
        client.clear_config_overrides(()).await?;
        Ok(())
    })
    .await;

    let failed = report_errors(&results, true);
    for node in results
        .into_iter()
        .filter_map(|(node, r)| r.is_ok().then_some(node))
    {
        c_success!("Removed all runtime configuration overrides of {node}");
    }
    finish(failed)
}

fn confirm_change(
    targets: &[(PlainNodeId, AdvertisedAddress<ControlPort>)],
    change: &str,
) -> anyhow::Result<()> {
    let nodes = itertools::join(targets.iter().map(|(id, _)| id), ", ");
    confirm_or_exit(&format!("{change} on {nodes}?"))
}

/// Prints the overrides of each node, after the errors of the nodes that failed. Returns the
/// number of failed nodes.
fn print_overrides(
    results: BTreeMap<PlainNodeId, Result<HashMap<String, String>, Status>>,
    changing: bool,
) -> usize {
    let failed = report_errors(&results, changing);
    if failed == results.len() {
        return failed;
    }

    let mut table = Table::new_styled();
    table.set_styled_header(vec!["NODE", "KEY", "VALUE"]);
    for (node, overrides) in results
        .into_iter()
        .filter_map(|(node, r)| r.ok().map(|overrides| (node, overrides)))
    {
        if overrides.is_empty() {
            table.add_row(vec![node.to_string(), "-".to_owned(), "-".to_owned()]);
        }
        let overrides: BTreeMap<_, _> = overrides.into_iter().collect();
        for (key, value) in overrides {
            table.add_row(vec![node.to_string(), key, value]);
        }
    }
    c_println!("{table}");
    failed
}

/// Prints the errors of the nodes that failed, and returns their number. `changing` tells whether
/// the nodes were asked to change their overrides.
fn report_errors<T>(results: &BTreeMap<PlainNodeId, Result<T, Status>>, changing: bool) -> usize {
    let mut failed = 0;
    for (node, result) in results {
        let Err(status) = result else { continue };
        failed += 1;
        match status.code() {
            // Nodes that don't know the RPC reply without a message
            Code::Unimplemented if status.message().is_empty() => c_error!(
                "{node}: runtime configuration overrides are not supported, the node may run an \
                 older version"
            ),
            // The request may have reached the node
            Code::DeadlineExceeded | Code::Cancelled | Code::Unknown | Code::Unavailable
                if changing =>
            {
                c_error!(
                    "{node}: {:?}: {}. The node may still have applied the change, check with \
                     `restatectl nodes overrides show`.",
                    status.code(),
                    status.message()
                )
            }
            code => c_error!("{node}: {code:?}: {}", status.message()),
        }
    }
    failed
}

fn finish(failed: usize) -> anyhow::Result<()> {
    if failed > 0 {
        anyhow::bail!("{failed} node(s) failed");
    }
    Ok(())
}

/// Runs `f` concurrently against the node control service of the targets.
async fn on_nodes<T, F, Fut>(
    targets: Vec<(PlainNodeId, AdvertisedAddress<ControlPort>)>,
    f: F,
) -> BTreeMap<PlainNodeId, Result<T, Status>>
where
    T: Send + 'static,
    F: Fn(NodeCtlSvcClient<Channel>) -> Fut,
    Fut: Future<Output = Result<T, Status>> + Send + 'static,
{
    let mut tasks = JoinSet::new();
    for (id, address) in targets {
        let call = f(client(address));
        tasks.spawn(async move { (id, call.await) });
    }
    tasks.join_all().await.into_iter().collect()
}

/// Resolves the selected nodes to their control addresses.
async fn targets(
    connection: &ConnectionInfo,
    selection: &NodeSelection,
) -> anyhow::Result<Vec<(PlainNodeId, AdvertisedAddress<ControlPort>)>> {
    // Talk to the given address only, without discovering the other nodes
    if let Some(address) = &connection.single_address {
        anyhow::ensure!(
            selection.nodes.is_empty(),
            "--nodes can't be combined with --single-address, which targets a single node"
        );
        let ident = client(address.clone())
            .get_ident(())
            .await
            .map_err(|status| {
                anyhow::anyhow!("failed to identify the node at {address}: {status}")
            })?
            .into_inner();
        let id = ident
            .node_id
            .map(|id| NodeId::from(id).id())
            .ok_or_else(|| anyhow::anyhow!("the node at {address} hasn't joined a cluster yet"))?;
        return Ok(vec![(id, address.clone())]);
    }

    let nodes_config = connection.get_nodes_configuration().await?;
    let address = |node| {
        connection
            .ctrl_address_for(&nodes_config, node)
            .into_owned()
    };
    let targets: Vec<_> = if selection.nodes.is_empty() {
        nodes_config
            .iter()
            .map(|(id, node)| (id, address(node)))
            .collect()
    } else {
        selection
            .nodes
            .iter()
            .map(|id| {
                nodes_config
                    .find_node_by_id(*id)
                    .map(|node| (*id, address(node)))
                    .map_err(|_| anyhow::anyhow!("Node {id} not found in cluster configuration"))
            })
            .collect::<anyhow::Result<_>>()?
    };
    anyhow::ensure!(
        !targets.is_empty(),
        "No nodes found in the cluster configuration"
    );
    Ok(targets)
}

fn client(address: AdvertisedAddress<ControlPort>) -> NodeCtlSvcClient<Channel> {
    let network = &CliContext::get().network;
    new_node_ctl_client(
        create_tonic_channel(address, network, DNSResolution::Gai),
        network,
    )
}
