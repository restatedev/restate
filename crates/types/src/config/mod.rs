// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
mod util;

use enumset::EnumSet;
pub use util::*;
mod admin;
mod aws;
mod bifrost;
#[cfg(feature = "clap")]
mod cli_option_overrides;
mod common;
mod dynamodb_store;
mod gcp;
mod gossip;
mod http;
mod ingress;
mod invocation;
mod kafka;
mod log_server;
mod metadata_server;
mod networking;
mod object_store;
mod query_engine;
mod rocksdb;
mod self_proposer;
mod throttling;
mod worker;

pub use admin::*;
pub use aws::*;
pub use bifrost::*;
#[cfg(feature = "clap")]
pub use cli_option_overrides::*;
pub use common::*;
pub use dynamodb_store::*;
pub use gcp::*;
pub use gossip::*;
pub use http::*;
pub use ingress::*;
pub use invocation::*;
pub use kafka::*;
pub use log_server::*;
pub use metadata_server::*;
pub use networking::*;
pub use object_store::*;
pub use query_engine::*;
pub use rocksdb::*;
pub use self_proposer::*;
pub use throttling::*;
pub use worker::*;

use std::fs;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use super::live::{LiveLoad, Pinned};
use crate::PlainNodeId;
use crate::errors::GenericError;
use crate::live::Live;
use crate::live::LiveLoadExt;
use crate::net::address::{
    AdvertisedAddress, ControlPort, FabricPort, ListenerPort, PeerNetAddress,
};
use crate::net::listener::AddressBook;
use crate::nodes_config::{QualifiedAddress, Role};

static CPU_COUNT: LazyLock<NonZeroU32> = LazyLock::new(|| {
    let cpu_count: u32 = num_cpus::get().try_into().unwrap_or(10);
    // fallback to 10 threads if we can't determine the number of cpus
    NonZeroU32::new(cpu_count).unwrap_or(NonZeroU32::new(10).unwrap())
});

/// Background work budget for a single database.
#[derive(Debug, Clone, Copy)]
pub struct BackgroundWorkBudget {
    pub max_background_flushes: NonZeroU32,
    pub max_background_compactions: NonZeroU32,
}

/// Computes the background work budget for partition-store and log-server databases.
///
/// The budget is split between partition-store (worker role) and log-server based on which
/// roles are active on this node. Flushes are split equally (they are latency-critical and
/// should not be starved), while compaction slots are weighted toward the partition-store
/// (~65%) since it typically has many more column families generating compaction demand.
///
/// Metadata-server and local-loglet always get a fixed small budget (1 flush, 1 compaction).
pub fn compute_background_work_budgets(
    roles: &EnumSet<Role>,
    rocksdb_high_priority_bg_threads: NonZeroU32,
    rocksdb_low_priority_bg_threads: NonZeroU32,
) -> BackgroundWorkBudgets {
    // local-loglet never runs alongside log-server, so its slot is not counted against the
    // shared pools below; it just gets a fixed minimal budget for the single-node case.
    let local_loglet = BackgroundWorkBudget {
        max_background_flushes: NonZeroU32::new(1).unwrap(),
        max_background_compactions: NonZeroU32::new(1).unwrap(),
    };

    let has_metadata_server = roles.contains(Role::MetadataServer);
    let has_worker = roles.contains(Role::Worker);
    let has_log_server = roles.contains(Role::LogServer);

    // ---- Flush budget ----
    //
    // Flushes run on the shared high-priority env thread pool. `max_background_flushes` only
    // bounds how many flushes a database *schedules* concurrently; all scheduled flushes
    // compete for the same pool with no per-db reservation. To guarantee no database ever
    // queues for a flush thread, we keep the sum of all per-db flush budgets within the pool,
    // carving it into non-overlapping shares:
    //
    //   - metadata-server: 1 reserved slot, but only when its role is active on this node.
    //   - log-server: a single reserved slot. Its data CF uses atomic_flush with one flushing
    //     CF, so it can never have more than one flush in flight. One slot fully utilises it,
    //     and because the slot is reserved, its latency-critical flushes never wait behind the
    //     partition-store's many-CF flush bursts.
    //   - partition-store (worker): the remainder. It has one CF per partition and benefits
    //     from real flush parallelism.
    //
    // local-loglet is excluded from the accounting: it never co-runs with log-server.
    //
    // On very small pools the remainder may collapse to 1; raise
    // `rocksdb-high-priority-threads` to give the partition-store more flush parallelism.
    let high_pri_pool = rocksdb_high_priority_bg_threads.get();
    let metadata_flush_reserve = if has_metadata_server { 1 } else { 0 };
    // virtually a single CF + atomic_flush => at most 2 flush jobs in flight
    let log_server_flush_reserve = if has_log_server { 2 } else { 0 };

    // partition-store gets the pool minus whatever reserves are actually active.
    let worker_flushes = if has_worker {
        high_pri_pool
            .saturating_sub(metadata_flush_reserve + log_server_flush_reserve)
            .max(1)
    } else {
        0
    };

    // Compute compaction budget: weighted split (worker ~65%, log-server ~35%)
    // Compactions are throughput-heavy; the partition-store with many CFs needs the lion's share.
    let total_compactions = rocksdb_low_priority_bg_threads.get();
    // at least 2
    let available_compactions = total_compactions.max(2);
    let (worker_compactions, log_server_compactions) = match (has_worker, has_log_server) {
        (true, true) => {
            let worker_share = ((available_compactions as f64 * 0.65).ceil() as u32).max(2);
            let log_server_share = available_compactions.saturating_sub(worker_share).max(2);
            (worker_share, log_server_share)
        }
        (true, false) => (available_compactions, available_compactions),
        (false, true) => (available_compactions, available_compactions),
        (false, false) => (2, 2),
    };

    BackgroundWorkBudgets {
        partition_store: BackgroundWorkBudget {
            max_background_flushes: NonZeroU32::new(worker_flushes).unwrap_or(NonZeroU32::MIN),
            max_background_compactions: NonZeroU32::new(worker_compactions)
                .unwrap_or(NonZeroU32::MIN),
        },
        log_server: BackgroundWorkBudget {
            max_background_flushes: NonZeroU32::MIN,
            max_background_compactions: NonZeroU32::new(log_server_compactions)
                .unwrap_or(NonZeroU32::MIN),
        },
        metadata_server: BackgroundWorkBudget {
            max_background_flushes: NonZeroU32::MIN,
            max_background_compactions: NonZeroU32::MIN,
        },
        local_loglet,
    }
}

/// Pre-computed background work budgets for all database types.
#[derive(Debug, Clone, Copy)]
pub struct BackgroundWorkBudgets {
    pub partition_store: BackgroundWorkBudget,
    pub log_server: BackgroundWorkBudget,
    pub metadata_server: BackgroundWorkBudget,
    pub local_loglet: BackgroundWorkBudget,
}

/// Overrides production profile
pub static PRODUCTION_PROFILE_DEFAULTS: LazyLock<Configuration> = LazyLock::new(|| {
    let mut default = Configuration::default();

    default.common.auto_provision = false;

    default
});

#[cfg(any(test, feature = "test-util"))]
enum TempOrPath {
    Temp(tempfile::TempDir),
    Path(PathBuf),
}

#[cfg(any(test, feature = "test-util"))]
impl TempOrPath {
    fn path(&self) -> &std::path::Path {
        match self {
            Self::Temp(temp) => temp.path(),
            Self::Path(path) => path,
        }
    }
}

static CONFIGURATION: LazyLock<Arc<ArcSwap<Configuration>>> = LazyLock::new(Arc::default);
#[cfg(not(any(test, feature = "test-util")))]
static NODE_BASE_DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

// Statics are never dropped, so the temp dir comes from `restate_test_util::tempdir()`, which
// removes it at process exit. It is only created on first use: processes that set an explicit
// base dir (e.g. restate-server nodes in integration tests) never need it.
#[cfg(any(test, feature = "test-util"))]
static NODE_BASE_DIR: parking_lot::RwLock<Option<TempOrPath>> = parking_lot::RwLock::new(None);

#[cfg(not(any(test, feature = "test-util")))]
pub fn node_dir() -> PathBuf {
    NODE_BASE_DIR
        .get()
        .expect("base_dir is initialized")
        .clone()
}

#[cfg(not(any(test, feature = "test-util")))]
pub fn data_dir(dir: &str) -> PathBuf {
    node_dir().join(dir)
}

#[cfg(any(test, feature = "test-util"))]
pub fn node_dir() -> PathBuf {
    if let Some(dir) = &*NODE_BASE_DIR.read() {
        return dir.path().to_path_buf();
    }
    NODE_BASE_DIR
        .write()
        .get_or_insert_with(|| TempOrPath::Temp(restate_test_util::tempdir().unwrap()))
        .path()
        .to_path_buf()
}

#[cfg(any(test, feature = "test-util"))]
pub fn data_dir(dir: &str) -> PathBuf {
    node_dir().join(dir)
}

pub fn node_filepath(filename: &str) -> PathBuf {
    node_dir().join(filename)
}

#[cfg(any(test, feature = "test-util"))]
pub fn set_base_temp_dir(path: PathBuf) {
    let mut guard = NODE_BASE_DIR.write();
    *guard = Some(TempOrPath::Path(path));
}

#[cfg(any(test, feature = "test-util"))]
pub fn reset_base_temp_dir() -> PathBuf {
    let mut guard = NODE_BASE_DIR.write();
    let new = restate_test_util::tempdir().unwrap();
    let path = PathBuf::from(new.path());
    *guard = Some(TempOrPath::Temp(new));
    path
}

#[cfg(any(test, feature = "test-util"))]
/// Reset the base temp dir and leaves the temporary directory in place after
/// the test is done (no automatic deletion)
pub fn reset_base_temp_dir_and_retain() -> PathBuf {
    let mut guard = NODE_BASE_DIR.write();
    let path = tempfile::TempDir::new().unwrap().keep();
    *guard = Some(TempOrPath::Path(path.clone()));
    path
}

/// Set the current configuration, this is temporary until we have a dedicated configuration loader
/// thread.
pub fn set_current_config(config: Configuration) {
    #[cfg(not(any(test, feature = "test-util")))]
    let proposed_cwd = config.common.base_dir().join(config.node_name());
    #[cfg(any(test, feature = "test-util"))]
    if let Some(base_dir) = config.common.base_dir_opt() {
        // overwrite temp directory if an explicit base dir was configured
        set_base_temp_dir(base_dir.clone().join(config.node_name()));
    }
    // todo: potentially validate the config
    CONFIGURATION.store(Arc::new(config));
    #[cfg(not(any(test, feature = "test-util")))]
    NODE_BASE_DIR.get_or_init(|| proposed_cwd);
    notify_config_update();
}

/// # Restate configuration file
///
/// Configuration for Restate server.
#[serde_as]
#[derive(Debug, Clone, Default, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[builder(default)]
#[serde(rename_all = "kebab-case")]
pub struct Configuration {
    #[serde(flatten)]
    pub common: CommonOptions,
    #[serde(flatten)]
    pub invocation: InvocationOptions,
    pub worker: WorkerOptions,
    pub admin: AdminOptions,
    pub ingress: IngressOptions,
    pub bifrost: BifrostOptions,
    pub metadata_server: MetadataServerOptions,
    pub networking: NetworkingOptions,
    pub log_server: LogServerOptions,
}

impl Configuration {
    /// The number of CPUs available to the current process.
    pub fn num_cpus() -> NonZeroU32 {
        *CPU_COUNT
    }

    /// A default configuration that exclusively uses unix sockets.
    pub fn new_unix_sockets() -> Self {
        let mut config = Configuration::default();
        config.common.fabric_listener_options.listen_mode = Some(ListenMode::Unix);
        config
            .common
            .set_derived_values(&config.networking)
            .unwrap();
        config
            .worker
            .set_derived_values(&config.common, &config.networking);
        config.bifrost.set_derived_values(&config.networking);
        config.admin.set_derived_values(&config.common);
        config
            .ingress
            .set_derived_values(&config.common, &config.networking);
        config
    }

    pub fn new_random_ports() -> Self {
        let mut config = Configuration::default();
        config.common.fabric_listener_options.use_random_ports = Some(true);
        config
            .common
            .set_derived_values(&config.networking)
            .unwrap();
        config
            .worker
            .set_derived_values(&config.common, &config.networking);
        config.bifrost.set_derived_values(&config.networking);
        config.admin.set_derived_values(&config.common);
        config
            .ingress
            .set_derived_values(&config.common, &config.networking);
        config
    }

    /// Whether the V2 planner on this node reads indexes:
    /// `experimental-enable-indexes` is on and
    /// `admin.query-engine.disable-index-reads` is off.
    pub fn index_reads_enabled(&self) -> bool {
        self.common.experimental.is_indexes_enabled()
            && !self.admin.query_engine.disable_index_reads
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn set(c: Configuration) {
        set_current_config(c);
    }
    /// Potentially fast access to a snapshot, should be used if an Updateable<T>
    /// isn't possible (Updateable trait is not object-safe, and requires mut to load()).
    /// Guard acquired doesn't track config updates. ~10x slower than Updateable's load().
    ///
    /// There’s only limited number of “fast” slots for borrowing from the underlying ArcSwap
    /// for each single thread (currently 8, but this might change). If these run out, the
    /// algorithm falls back to slower path (fallback to `snapshot()`).
    ///
    /// If too many Guards are kept around, the performance might be poor. These are not intended
    /// to be stored in data structures or used across async yield points.
    pub fn pinned() -> Pinned<Configuration> {
        let c: &Arc<ArcSwap<_>> = &CONFIGURATION;
        Pinned::new(c)
    }

    /// The best way to access live when holding a mutable [`LiveLoad`] is
    /// viable.
    ///
    /// ~10% slower than [`Self::current()`] to create (YMMV), [`LiveLoad::live_load()`] is as fast as accessing local objects,
    /// and will always load the latest configuration reference. The downside is that [`LiveLoad::live_load()`] requires
    /// exclusive reference. This should be the preferred method for accessing the live value.
    /// Avoid using [`Self::with_current`] or [`Self::current`] in tight loops. Instead, get a new live value,
    /// and pass it down to the loop by value for very efficient access.
    pub fn live() -> Live<Self> {
        Live::from(CONFIGURATION.clone())
    }

    /// Create an updateable that projects a part of the config
    pub fn map_live<F, U>(f: F) -> impl LiveLoad<Live = U>
    where
        F: FnMut(&Configuration) -> &U + Send + Sync + 'static + Clone,
        U: Clone,
    {
        Configuration::live().map(f)
    }

    pub fn watcher() -> ConfigWatch {
        ConfigWatch::new(CONFIG_UPDATE.subscribe())
    }

    pub fn apply_cascading_values(mut self) -> Self {
        self.worker.storage.apply_common(&self.common);
        self.bifrost.apply_common(&self.common);
        self.bifrost.set_derived_values(&self.networking);
        self.metadata_server.apply_common(&self.common);
        self.log_server.apply_common(&self.common);
        // Only once the sections have inherited from it: each section applies the common
        // section's deprecated `rocksdb-disable-l0-l1-compression` to its own default compression.
        self.common
            .rocksdb
            .fold_deprecated_l0_l1_compression(RocksDbCompression::default());

        // Compute and apply role-aware background work budgets for all databases.
        let budgets = compute_background_work_budgets(
            &self.common.roles,
            self.common.rocksdb_high_priority_bg_threads(),
            self.common.rocksdb_low_priority_bg_threads(),
        );
        self.worker
            .storage
            .apply_background_work_budget(&budgets.partition_store);
        self.log_server
            .apply_background_work_budget(&budgets.log_server);
        self.metadata_server
            .apply_background_work_budget(&budgets.metadata_server);
        self.bifrost
            .local
            .apply_background_work_budget(&budgets.local_loglet);

        self
    }

    pub fn roles(&self) -> &EnumSet<Role> {
        &self.common.roles
    }
    pub fn has_role(&self, role: Role) -> bool {
        self.common.roles.contains(role)
    }

    pub fn node_name(&self) -> &str {
        self.common.node_name()
    }

    /// Resolves the control advertisement while control shares the fabric listener.
    pub fn control_advertised_address(
        &self,
        address_book: &AddressBook,
    ) -> AdvertisedAddress<ControlPort> {
        self.common.control_advertised_address(address_book)
    }

    /// The control address this node dials itself at: its fabric advertisement, which every node
    /// must be able to reach, on the listener control shares. The control advertisement is for
    /// tools and may be a route the node itself cannot reach, such as a published Docker port or
    /// a proxy.
    pub fn own_control_address(
        &self,
        address_book: &AddressBook,
    ) -> AdvertisedAddress<ControlPort> {
        self.common.advertised_address(address_book).into_control()
    }

    /// The fabric addresses this node publishes for callers in specific locations.
    pub fn advertised_addresses(&self) -> Vec<QualifiedAddress<FabricPort>> {
        self.common.advertised_addresses()
    }

    /// The control addresses this node publishes for callers in specific locations. Without a
    /// configured control list, these are the fabric entries, because control RPCs share the
    /// fabric listener.
    pub fn control_advertised_addresses(&self) -> Vec<QualifiedAddress<ControlPort>> {
        self.common.control_advertised_addresses()
    }

    /// Dumps the configuration to a string
    pub fn dump(&self) -> Result<String, GenericError> {
        Ok(toml::to_string_pretty(self)?)
    }

    /// Checks whether the given configuration is valid. Returns an [`InvalidConfigurationError`]
    /// it if is not valid.
    pub fn validate(&self) -> Result<(), InvalidConfigurationError> {
        if self
            .common
            .force_node_id
            .is_some_and(|force_node_id| force_node_id == PlainNodeId::new(0))
        {
            return Err(InvalidConfigurationError::ForceNodeIdZero);
        }

        // Matches the visible-ASCII rule the invoker applies to its outbound
        // `x-restate-cluster-name`, so callers can always send and compare it.
        if self.common.reject_misdirected_requests
            && !self
                .common
                .cluster_name()
                .chars()
                .all(|c| (' '..='~').contains(&c))
        {
            return Err(InvalidConfigurationError::InvalidClusterName {
                cluster_name: self.common.cluster_name().to_owned(),
            });
        }

        if self.common.node_name.is_none() {
            // If the node name is not set, we will fallback to use hostname as the node name.
            // So to avoid changing hostname to make data loss, we must validate the directory's entry.
            let dirs = read_subdirs(&self.common.base_dir());
            match dirs.len().cmp(&1) {
                std::cmp::Ordering::Less => {
                    // If it's an empty directory, it's safe to use default behavior.
                }
                std::cmp::Ordering::Equal => {
                    // If there is only one directory, it must be the node name.
                    // And if it's not equal to hostname, return an error.
                    if self.common.node_name() != dirs[0].to_string_lossy() {
                        return Err(InvalidConfigurationError::RequiredNodeName(format!(
                            "The working directory '{}' contains data from node '{}' but the default node name is '{}'. This would ignore the existing data. To avoid accidental misconfigurations, you have to explicitly specify the node name to tell Restate to resume from the existing data or to start a fresh node.",
                            self.common.base_dir().to_string_lossy(),
                            dirs[0].to_string_lossy(),
                            self.common.node_name()
                        )));
                    }
                }
                std::cmp::Ordering::Greater => {
                    return Err(InvalidConfigurationError::RequiredNodeName(format!(
                        "The working directory '{}' contains data from multiple nodes. Please specify the node name to not accidentally start with the wrong data.",
                        self.common.base_dir().to_string_lossy()
                    )));
                }
            }
        }

        self.worker
            .snapshots
            .validate_upload_sizes()
            .map_err(InvalidConfigurationError::InvalidSnapshotUploadSizes)?;

        self.validate_tls()?;
        self.validate_advertised_addresses()
    }

    fn validate_tls(&self) -> Result<(), InvalidConfigurationError> {
        self.common
            .fabric_tls()
            .map(FabricTlsOptions::validate)
            .transpose()
            .map_err(|err| InvalidConfigurationError::Tls(err.to_string()))?;

        let ingress_tls = self
            .ingress
            .tls
            .resolve("ingress.tls", self.common.raw_tls())
            .map_err(|err| InvalidConfigurationError::Tls(err.to_string()))?;
        if let Some(tls) = ingress_tls.filter(|tls| tls.mode == TlsMode::Require) {
            if self.ingress.ingress_listener_options().listen_mode() == ListenMode::Unix {
                return Err(InvalidConfigurationError::Tls(
                    "[ingress.tls] TLS mode is 'require' but the ingress listener only listens on \
                     unix sockets. TLS is not supported for unix sockets."
                        .to_owned(),
                ));
            }
            for (key, address) in [
                (
                    "ingress.advertised-address",
                    self.ingress
                        .ingress_listener_options()
                        .configured_advertised_address(),
                ),
                (
                    "ingress.advertised-ingress-endpoint",
                    self.ingress.advertised_ingress_endpoint.as_ref(),
                ),
            ] {
                if let Some(address) = address {
                    tls.validate_advertised_address(address).map_err(|err| {
                        InvalidConfigurationError::AdvertisedAddress {
                            key,
                            address: address.to_string(),
                            reason: err.to_string(),
                        }
                    })?;
                }
            }
        }

        let admin_tls = self
            .admin
            .tls
            .resolve("admin.tls", self.common.raw_tls())
            .map_err(|err| InvalidConfigurationError::Tls(err.to_string()))?;
        if let Some(tls) = admin_tls.filter(|tls| tls.mode == TlsMode::Require) {
            if self.admin.admin_listener_options().listen_mode() == ListenMode::Unix {
                return Err(InvalidConfigurationError::Tls(
                    "[admin.tls] TLS mode is 'require' but the admin listener only listens on unix \
                     sockets. TLS is not supported for unix sockets."
                        .to_owned(),
                ));
            }
            for (key, address) in [
                (
                    "admin.advertised-address",
                    self.admin
                        .admin_listener_options()
                        .configured_advertised_address(),
                ),
                (
                    "admin.advertised-admin-endpoint",
                    self.admin.advertised_admin_endpoint.as_ref(),
                ),
            ] {
                if let Some(address) = address {
                    tls.validate_advertised_address(address).map_err(|err| {
                        InvalidConfigurationError::AdvertisedAddress {
                            key,
                            address: address.to_string(),
                            reason: err.to_string(),
                        }
                    })?;
                }
            }
        }

        Ok(())
    }

    /// Checks the advertised addresses set in the configuration. Inferred addresses are always
    /// dialable, so only explicit values can fail.
    fn validate_advertised_addresses(&self) -> Result<(), InvalidConfigurationError> {
        // These two are published as scalars in `NodesConfiguration`.
        check_advertised_address(
            "advertised-address",
            self.common
                .fabric_listener_options
                .configured_advertised_address(),
            true,
        )?;
        check_advertised_address(
            "ctrl-advertised-address",
            self.common.control.ctrl_advertised_address.as_ref(),
            true,
        )?;
        check_advertised_address(
            "admin.advertised-address",
            self.admin
                .admin_listener_options()
                .configured_advertised_address(),
            false,
        )?;
        check_advertised_address(
            "admin.advertised-admin-endpoint",
            self.admin.advertised_admin_endpoint.as_ref(),
            false,
        )?;
        check_advertised_address(
            "ingress.advertised-address",
            self.ingress
                .ingress_listener_options()
                .configured_advertised_address(),
            false,
        )?;
        check_advertised_address(
            "ingress.advertised-ingress-endpoint",
            self.ingress.advertised_ingress_endpoint.as_ref(),
            false,
        )?;
        let required_tls = self
            .common
            .fabric_tls()
            .filter(|tls| tls.mode == TlsMode::Require);
        check_advertised_address_list(
            "advertised-addresses",
            &self.common.advertised_addresses,
            required_tls,
        )?;
        check_advertised_address_list(
            "ctrl-advertised-addresses",
            &self.common.control.ctrl_advertised_addresses,
            required_tls,
        )?;
        if let MetadataClientKind::Replicated { addresses } = &self.common.metadata_client.kind {
            for address in addresses {
                check_advertised_address("metadata-client.addresses", Some(address), false)?;
            }
        }
        Ok(())
    }
}

/// Rejects an address this binary cannot dial. When `published` is set, also rejects spellings
/// that older Restate versions cannot decode, because the address ends up in cluster metadata.
fn check_advertised_address<P: ListenerPort>(
    key: &'static str,
    address: Option<&AdvertisedAddress<P>>,
    published: bool,
) -> Result<(), InvalidConfigurationError> {
    let Some(address) = address else {
        return Ok(());
    };
    let reason = match address.clone().into_address() {
        Err(err) => err.to_string(),
        Ok(_) if published && !address.decodes_in_older_versions() => {
            "older Restate versions cannot read this address in cluster metadata".to_owned()
        }
        Ok(_) => return Ok(()),
    };
    Err(InvalidConfigurationError::AdvertisedAddress {
        key,
        address: address.to_string(),
        reason,
    })
}

/// The most entries an advertised address list may hold.
const MAX_ADVERTISED_ADDRESSES: usize = 8;

/// Rejects a list this node cannot publish: more than [`MAX_ADVERTISED_ADDRESSES`] entries, an
/// entry this binary cannot dial, a second entry with the same scheme at the same location, or,
/// when `required_tls` is set, an entry that is not an HTTPS address. A caller takes one entry
/// and never retries on another, and nothing in an entry would tell it which of two `http`
/// addresses at one location to take, so a location holds one address per scheme. The `prefer`
/// warnings are logged at node startup next to the scalar's instead, because this runs before
/// logging is set up and again on every reload. Lists are read only by versions that decode every
/// address shape, so their entries need not be readable by older versions.
fn check_advertised_address_list<P: ListenerPort>(
    key: &'static str,
    entries: &[AdvertisedAddressEntry<P>],
    required_tls: Option<&FabricTlsOptions>,
) -> Result<(), InvalidConfigurationError> {
    if entries.len() > MAX_ADVERTISED_ADDRESSES {
        return Err(InvalidConfigurationError::AdvertisedAddressList {
            key,
            reason: format!(
                "{} entries exceed the limit of {MAX_ADVERTISED_ADDRESSES}",
                entries.len()
            ),
        });
    }
    let mut known: Vec<(&str, &AdvertisedAddressEntry<P>)> = Vec::with_capacity(entries.len());
    for entry in entries {
        let invalid = |reason: String| InvalidConfigurationError::AdvertisedAddress {
            key,
            address: entry.address.to_string(),
            reason,
        };
        let address = entry
            .address
            .clone()
            .into_address()
            .map_err(|err| invalid(err.to_string()))?;
        if let Some(tls) = required_tls {
            tls.validate_advertised_address(&entry.address)
                .map_err(|err| invalid(err.to_string()))?;
        }
        // `unix:` and `grpc+unix:` dial the same socket, so they count as one scheme.
        let scheme = match &address {
            PeerNetAddress::Uds(_) => "unix",
            PeerNetAddress::Http(_) if address.is_tls() => "https",
            PeerNetAddress::Http(_) => "http",
        };
        if let Some((_, earlier)) = known
            .iter()
            .find(|(known, earlier)| *known == scheme && earlier.location == entry.location)
        {
            let scope = entry
                .location
                .as_ref()
                .map_or_else(|| "every caller".to_owned(), ToString::to_string);
            return Err(invalid(format!(
                "'{earlier}' is already the {scheme} address for {scope}; a location holds one address per scheme"
            )));
        }
        known.push((scheme, entry));
    }
    Ok(())
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidConfigurationError {
    #[error(
        "force-node-id can not be 0 since it is a reserved value. Please choose a non-zero value or unset this option. Existing clusters will be auto-migrated"
    )]
    ForceNodeIdZero,
    #[error("could not derive bind address: {0}")]
    DeriveBindAddress(String),
    #[error("node-name is required: {0}")]
    RequiredNodeName(String),
    #[error(
        "cluster-name '{cluster_name}' must be visible ASCII when reject-misdirected-requests is enabled"
    )]
    InvalidClusterName { cluster_name: String },
    #[error("invalid {key} '{address}': {reason}")]
    AdvertisedAddress {
        key: &'static str,
        address: String,
        reason: String,
    },
    #[error("invalid [worker.snapshots] setting: {0}")]
    InvalidSnapshotUploadSizes(String),
    #[error("invalid TLS configuration: {0}")]
    Tls(String),
    #[error("invalid {key}: {reason}")]
    AdvertisedAddressList { key: &'static str, reason: String },
}

/// Migrates a single field from a deprecated config location to its new one.
///
/// `deprecated` is `Some` iff the user set the field at the old location (the all-Option shadow
/// type the deprecated location deserializes into makes this unambiguous). When set, the value
/// is moved into `new` and a deprecation warning is printed — even if the new location also has
/// a value, the deprecated one wins so the user's prior effective behavior is preserved during
/// the migration window.
fn apply_deprecated_field<T>(
    new: &mut T,
    deprecated: Option<T>,
    new_base: &str,
    field: &'static str,
    new_field: Option<&'static str>,
) {
    if let Some(value) = deprecated {
        let new_field = new_field.unwrap_or(field);
        print_warning_deprecated_config_option(field, Some(&format!("{new_base}.{new_field}")));
        *new = value;
    }
}

/// Same as [`apply_deprecated_field`], but for canonical fields that are themselves `Option<T>`.
/// The shadow side carries `Option<T>` (single layer) using `Some` as the "user set this" flag.
fn apply_deprecated_field_optional<T>(
    new: &mut Option<T>,
    deprecated: Option<T>,
    new_base: &str,
    field: &str,
    new_field: Option<&'static str>,
) {
    if deprecated.is_some() {
        let new_field = new_field.unwrap_or(field);
        print_warning_deprecated_config_option(field, Some(&format!("{new_base}.{new_field}")));
        *new = deprecated;
    }
}

#[allow(dead_code)]
fn print_warning_deprecated_config_option(deprecated: &str, replacement: Option<&str>) {
    // we can't use tracing since config loading happens before tracing is initialized
    if let Some(replacement) = replacement {
        eprintln!(
            "Using the deprecated config option '{deprecated}' instead of '{replacement}'. Please update the config to use '{replacement}' instead."
        );
    } else {
        eprintln!("Using the deprecated config option '{deprecated}'.");
    }
}

#[allow(unused)]
fn print_warning_deprecated_value(option: &str, value: &str, help_msg: &str) {
    eprintln!("Value '{value}' of config option '{option}' is deprecated: {help_msg}")
}

/// read_subdirs reads the given directory and returns a vector of subdirectories.
/// If the directory does not exist, it returns an empty vector.
fn read_subdirs(dir: &PathBuf) -> Vec<PathBuf> {
    if !dir.exists() {
        return vec![];
    }

    let paths = fs::read_dir(dir).unwrap();
    let dirs: Vec<PathBuf> = paths
        .filter(|path| path.as_ref().unwrap().path().is_dir())
        .map(|path| path.as_ref().unwrap().file_name().into())
        .collect();

    dirs
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn validate_checks_configured_advertised_addresses() {
        // `key` is a dotted path into the configuration, e.g. `admin.advertised-address`.
        let validate = |key: &str, value: serde_json::Value| {
            let mut config = Configuration::default();
            config.common.set_node_name("validate-addresses");
            let mut json = serde_json::to_value(&config).unwrap();
            let target = key
                .split('.')
                .fold(&mut json, |target, part| &mut target[part]);
            *target = value;
            serde_json::from_value::<Configuration>(json)
                .unwrap()
                .validate()
        };

        let grpc_unix = json!("grpc+unix:/run/f.sock");
        let entries = |entries: &[&str]| json!(entries);
        let hosts: Vec<String> = (0..9)
            .map(|i| format!("us-east1@http://h{i}:5122"))
            .collect();
        let nine: Vec<&str> = hosts.iter().map(String::as_str).collect();
        for (key, value, valid) in [
            ("advertised-address", json!("unix:/run/f.sock"), true),
            ("advertised-address", grpc_unix.clone(), false),
            (
                "advertised-address",
                json!("restate+unix:/run/f.sock"),
                false,
            ),
            // Used to pass startup and then panic the peers that dialed it.
            ("advertised-address", json!("ftp://h:21"), false),
            ("ctrl-advertised-address", grpc_unix.clone(), false),
            ("admin.advertised-address", grpc_unix.clone(), false),
            (
                "ingress.advertised-address",
                json!("restate+tcp://h:8080"),
                false,
            ),
            // Seeds are never published, so the explicit gRPC spelling is fine there.
            ("metadata-client.addresses", json!([grpc_unix]), true),
            // Lists are read only by versions that decode every address shape, so the explicit
            // gRPC spelling is fine in them too.
            (
                "advertised-addresses",
                entries(&[
                    "us-east1.az1@http://10.1.7.3:5122",
                    "us-east1@https://node-7.us-east1.internal",
                ]),
                true,
            ),
            (
                "ctrl-advertised-addresses",
                entries(&["external@grpc+unix:/run/c.sock"]),
                true,
            ),
            // A bare address is an entry for every caller.
            ("advertised-addresses", entries(&["http://h:5122"]), true),
            (
                "advertised-addresses",
                entries(&["us-east1@ftp://h:21"]),
                false,
            ),
            // A location holds one address per scheme; bare entries share the no-location scope.
            (
                "advertised-addresses",
                entries(&[
                    "us-east1@http://a:5122",
                    "us-east1@https://a:5123",
                    "http://a:5122",
                ]),
                true,
            ),
            (
                "advertised-addresses",
                entries(&["us-east1@http://a:5122", "us-east1@http://b:5122"]),
                false,
            ),
            (
                "advertised-addresses",
                entries(&["http://a:5122", "http://b:5122"]),
                false,
            ),
            (
                "ctrl-advertised-addresses",
                entries(&["unix:/a.sock", "grpc+unix:/b.sock"]),
                false,
            ),
            ("advertised-addresses", entries(&nine), false),
        ] {
            assert_eq!(
                validate(key, value.clone()).is_ok(),
                valid,
                "{key} = {value}"
            );
        }

        let err = validate("advertised-address", grpc_unix).unwrap_err();
        assert!(matches!(
            err,
            InvalidConfigurationError::AdvertisedAddress {
                key: "advertised-address",
                ..
            }
        ));
        assert!(err.to_string().contains("older Restate versions"), "{err}");

        let err = validate(
            "advertised-addresses",
            entries(&["http://a:5122", "http://b:5122"]),
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("'http://a:5122/' is already the http address for every caller"),
            "{err}"
        );

        let err = validate("advertised-addresses", entries(&nine)).unwrap_err();
        assert!(
            matches!(
                err,
                InvalidConfigurationError::AdvertisedAddressList {
                    key: "advertised-addresses",
                    ..
                }
            ),
            "{err}"
        );
    }

    #[test]
    fn read_subdirs_did_not_exist() {
        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();
        assert!(fs::remove_dir(temp_dir).is_ok());
        assert!(read_subdirs(&temp_dir_path).is_empty());
    }

    #[test]
    fn read_subdirs_empty() {
        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();
        assert!(read_subdirs(&temp_dir_path).is_empty());
    }

    #[test]
    fn read_subdirs_with_subdirs_and_files() {
        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();

        fs::create_dir(temp_dir.path().join("dir1")).unwrap();
        fs::create_dir(temp_dir.path().join("dir2")).unwrap();
        fs::File::create_new(temp_dir.path().join("file1")).unwrap();

        let mut sub_dirs = read_subdirs(&temp_dir_path);
        sub_dirs.sort();

        let expect_sub_dirs = [
            std::path::Path::new("dir1").to_path_buf(),
            std::path::Path::new("dir2").to_path_buf(),
        ];
        assert_eq!(sub_dirs, expect_sub_dirs);
    }

    #[test]
    fn http2_max_connection_age_resolution() {
        let parse = |age: Option<&str>| {
            let config = Configuration::default();
            let mut json = serde_json::to_value(&config).unwrap();
            if let Some(age) = age {
                json["worker"]["invoker"]["http2-max-connection-age"] = json!(age);
            }
            serde_json::from_value::<Configuration>(json)
                .unwrap()
                .worker
                .invoker
                .service_client
                .http
                .http2_max_connection_age()
        };

        let min = std::time::Duration::from_secs(30);
        // Unset: defaults to 5 minutes.
        assert_eq!(parse(None), Some(std::time::Duration::from_secs(300)));
        // Zero: no age-based eviction.
        assert_eq!(parse(Some("0")), None);
        // Below the minimum: raised to 30 seconds.
        assert_eq!(parse(Some("1s")), Some(min));
        assert_eq!(parse(Some("29s")), Some(min));
        // At or above the minimum: kept as configured.
        assert_eq!(parse(Some("30s")), Some(min));
        assert_eq!(parse(Some("45s")), Some(std::time::Duration::from_secs(45)));
        assert_eq!(
            parse(Some("1h")),
            Some(std::time::Duration::from_secs(3600))
        );
    }

    #[test]
    fn validate_requires_header_safe_cluster_name_for_misdirected_requests() {
        let config = |cluster_name: &str, reject: bool| {
            let mut json = serde_json::to_value(Configuration::default()).unwrap();
            json["cluster-name"] = json!(cluster_name);
            json["reject-misdirected-requests"] = json!(reject);
            serde_json::from_value::<Configuration>(json).unwrap()
        };

        // With the option off, an unusable cluster name is still accepted.
        assert!(config("invalid\ncluster", false).validate().is_ok());

        let err = config("invalid\ncluster", true).validate().unwrap_err();
        assert!(matches!(
            err,
            InvalidConfigurationError::InvalidClusterName { .. }
        ));

        assert!(matches!(
            config("clüster", true).validate().unwrap_err(),
            InvalidConfigurationError::InvalidClusterName { .. }
        ));

        assert!(config("valid-cluster", true).validate().is_ok());
    }

    #[test]
    fn configuration_validate_empty_base_dir() {
        let mut config = Configuration::default();
        assert!(config.validate().is_ok());

        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();
        config.common.base_dir = Some(temp_dir_path);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn configuration_validate_base_dir_one_subdir() {
        let mut config = Configuration::default();
        assert!(config.validate().is_ok());

        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();
        config.common.base_dir = Some(temp_dir_path);

        fs::create_dir(temp_dir.path().join("dir1")).unwrap();
        let valid_result = config.validate();
        assert!(valid_result.is_err());
        match valid_result.unwrap_err() {
            InvalidConfigurationError::RequiredNodeName(_) => {}
            _ => panic!("Shoule be RequiredNodeName error"),
        }
    }

    #[test]
    fn configuration_validate_base_dir_multi_subdir() {
        let mut config = Configuration::default();
        assert!(config.validate().is_ok());

        let temp_dir = restate_test_util::tempdir().unwrap();
        let temp_dir_path = temp_dir.path().to_path_buf();
        config.common.base_dir = Some(temp_dir_path);

        fs::create_dir(temp_dir.path().join("dir1")).unwrap();
        fs::create_dir(temp_dir.path().join("dir2")).unwrap();
        let valid_result = config.validate();
        assert!(valid_result.is_err());
        match valid_result.unwrap_err() {
            InvalidConfigurationError::RequiredNodeName(_) => {}
            _ => panic!("Shoule be RequiredNodeName error"),
        }
    }
}
