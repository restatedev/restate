// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::net::IpAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::{Context, bail};
use enumset::EnumSet;
use paste::paste;
use serde::{Deserialize, Deserializer, Serialize};
use serde_with::serde_as;

use restate_serde_util::SerdeableHeaderHashMap;
use restate_util_bytecount::NonZeroByteCount;
use restate_util_time::{FriendlyDuration, NonZeroFriendlyDuration};
use tracing::warn;

use super::{
    CPU_COUNT, DEFAULT_MESSAGE_SIZE_LIMIT, GossipOptions, InvalidConfigurationError,
    ObjectStoreOptions, PerfStatsLevel, RocksDbOptions,
};
use crate::PlainNodeId;
use crate::config::dynamodb_store::DynamoDbOptions;
use crate::config::{DeprecatedServiceClientOptions, NetworkingOptions};
use crate::locality::NodeLocation;
use crate::net::address::{AdvertisedAddress, AdvertisedHost, ListenerPort};
use crate::net::address::{BindAddress, ControlPort, FabricPort, TokioConsolePort};
use crate::net::listener::AddressBook;
use crate::nodes_config::{QualifiedAddress, Role};
use crate::replication::ReplicationProperty;
use crate::retries::RetryPolicy;

const MIN_ROCKSDB_MEMORY: NonZeroByteCount =
    NonZeroByteCount::new(NonZeroUsize::new(256 * 1024 * 1024).unwrap());

const MIN_MEMTABLE_TOTAL_BUDGET: NonZeroByteCount =
    NonZeroByteCount::new(NonZeroUsize::new(32 * 1024 * 1024).unwrap());

const DEFAULT_STORAGE_DIRECTORY: &str = "restate-data";

static HOSTNAME: LazyLock<String> = LazyLock::new(|| {
    hostname::get()
        .map(|h| h.into_string().expect("hostname is valid unicode"))
        .unwrap_or_else(|_| "INVALID_HOSTANAME".to_owned())
});

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
#[cfg_attr(feature = "clap", clap(rename_all = "kebab-case"))]
pub enum ListenMode {
    /// Exclusively listen on unix domain sockets
    ///
    /// If set, all services will listen exclusively on unix sockets, each service
    /// will create a socket file under the data directory.
    Unix,
    /// Exclusively listen on TCP sockets
    Tcp,
    /// [default] Listen on both Unix and TCP sockets
    #[default]
    All,
}

impl ListenMode {
    pub fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    pub fn is_tcp_enabled(&self) -> bool {
        matches!(self, Self::Tcp | Self::All)
    }

    pub fn is_uds_enabled(&self) -> bool {
        matches!(self, Self::Unix | Self::All)
    }
}

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct ListenerOptions<P: ListenerPort + 'static> {
    /// Use random ports instead of the default port
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) use_random_ports: Option<bool>,

    /// Listen on unix-sockets, TCP sockets, or both.
    ///
    /// The default is to listen on both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) listen_mode: Option<ListenMode>,

    /// Hostname to advertise for this service
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) advertised_host: Option<AdvertisedHost>,

    /// Local interface IP address to listen on
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bind_ip: Option<IpAddr>,

    /// Network port to listen on
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bind_port: Option<u16>,

    /// The combination of `bind-ip` and `bind-port` that will be used to bind
    ///
    /// This has precedence over `bind-ip` and `bind-port`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bind_address: Option<BindAddress<P>>,

    /// Address that other nodes will use to connect to this service.
    ///
    /// The full prefix that will be used to advertise this service publicly.
    /// For example, if this is set to `https://my-host` then others will use this
    /// as base URL to connect to this service.
    ///
    /// If unset, the advertised address will be inferred from public address of this node
    /// or it'll use the value supplied in `advertised-host` if set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    advertised_address: Option<AdvertisedAddress<P>>,
}

impl<P: ListenerPort + 'static> ListenerOptions<P> {
    /// Assumes the input is some "common" base that we want to use if our current
    /// value is not set.
    pub fn merge<O: ListenerPort>(&mut self, other: &ListenerOptions<O>) {
        // Notes:
        // - We don't inherit the advertised address.
        // - We don't inherit the port
        if self.use_random_ports.is_none() && other.use_random_ports.is_some() {
            self.use_random_ports = other.use_random_ports;
        }

        if self.listen_mode.is_none() && other.listen_mode.is_some() {
            self.listen_mode = other.listen_mode;
        }

        if self.bind_ip.is_none() && other.bind_ip.is_some() {
            self.bind_ip = other.bind_ip;
        }

        if self.advertised_host.is_none() && self.advertised_address.is_none() {
            self.advertised_host.clone_from(&other.advertised_host);
        }
    }

    pub fn listen_mode(&self) -> ListenMode {
        self.listen_mode.unwrap_or_default()
    }

    pub fn bind_address(&self) -> BindAddress<P> {
        self.bind_address.clone().unwrap_or_else(|| {
            BindAddress::from_parts(
                self.bind_ip,
                self.bind_port,
                self.use_random_ports.unwrap_or(false),
            )
        })
    }

    pub fn advertised_address(&self, address_book: &AddressBook) -> AdvertisedAddress<P> {
        self.advertised_address
            .clone()
            .unwrap_or_else(|| address_book.guess_advertised_address(self.advertised_host.as_ref()))
    }

    /// The advertised address set in the configuration, if any.
    pub(super) fn configured_advertised_address(&self) -> Option<&AdvertisedAddress<P>> {
        self.advertised_address.as_ref()
    }
}

impl<P: ListenerPort> Default for ListenerOptions<P> {
    fn default() -> Self {
        Self {
            use_random_ports: None,
            listen_mode: None,
            advertised_host: None,
            bind_ip: None,
            bind_port: None,
            bind_address: None,
            advertised_address: None,
        }
    }
}

/// An advertised address for the callers in one location, written `location@address`, or for
/// every caller, written as a bare `address`.
///
/// `location` is written like the node `location`, as `region` or `region.zone`, and names where
/// the callers are: those whose own location starts with it may use `address`. An entry without
/// a location is for every caller and is preferred over the plain advertised address, which
/// stays what older Restate versions read.
#[derive(
    Debug, Clone, PartialEq, Eq, serde_with::SerializeDisplay, serde_with::DeserializeFromStr,
)]
pub struct AdvertisedAddressEntry<P: ListenerPort> {
    pub address: AdvertisedAddress<P>,
    pub location: Option<NodeLocation>,
}

impl<P: ListenerPort> std::fmt::Display for AdvertisedAddressEntry<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.location {
            Some(location) => write!(f, "{location}@{}", self.address),
            None => write!(f, "{}", self.address),
        }
    }
}

impl<P: ListenerPort> FromStr for AdvertisedAddressEntry<P> {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // The text before the first `@` is the location when it reads as one: a location never
        // contains `:`, while an address with an `@` in its path, such as
        // `unix:/run/user@host.sock`, always has a `:` before it. A bare address is an entry for
        // every caller.
        let s = s.trim();
        let (location, address) = match s.split_once('@') {
            Some((location, address)) if !location.contains(':') => {
                let location: NodeLocation = location
                    .parse()
                    .with_context(|| format!("'{s}' has an invalid location"))?;
                if location.is_empty() {
                    bail!(
                        "'{s}' has an empty location; write a bare address for an entry for \
                         every caller"
                    );
                }
                (Some(location), address)
            }
            _ => (None, s),
        };
        let address = address
            .parse()
            .with_context(|| format!("'{s}' has an invalid address"))?;
        Ok(Self { address, location })
    }
}

#[cfg(feature = "schemars")]
impl<P: ListenerPort> schemars::JsonSchema for AdvertisedAddressEntry<P> {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        format!("AdvertisedAddressEntry-{}", P::NAME).into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        format!(
            "{}::AdvertisedAddressEntry[{}]",
            std::module_path!(),
            P::NAME
        )
        .into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "title": "advertised address for callers in a location",
            "description": "An entry `location@address`: the address that callers whose own location \
                starts with `location`, written as `region` or `region.zone`, use for this node. \
                A bare `address` is for every caller and is preferred over the plain advertised \
                address, which older Restate versions keep using.",
            "examples": [
                "us-east1.az1@http://10.1.7.3:5122",
                "us-east1@https://node-7.us-east1.internal",
                "external@http://localhost:15122",
                "https://node-7.example.com"
            ]
        })
    }
}

/// Deserializes an advertised address list from a list of entry strings, or from one string of
/// comma-separated entries, which is the shape an environment variable takes. An empty
/// string is an empty list; an empty entry is an error, so a stray comma cannot drop a route.
pub(super) fn deserialize_address_entries<'de, D, P>(
    deserializer: D,
) -> Result<Vec<AdvertisedAddressEntry<P>>, D::Error>
where
    D: Deserializer<'de>,
    P: ListenerPort,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    #[serde(
        expecting = "a list of `location@address` or `address` strings, or one \
                         comma-separated string"
    )]
    enum Repr {
        List(Vec<String>),
        Text(String),
    }
    let entries = match Repr::deserialize(deserializer)? {
        Repr::List(entries) => entries,
        Repr::Text(text) if text.trim().is_empty() => Vec::new(),
        Repr::Text(text) => text.split(',').map(str::to_owned).collect(),
    };
    entries
        .iter()
        .map(|entry| entry.parse().map_err(serde::de::Error::custom))
        .collect()
}

/// Deserializes a path list from a list of strings, or from one comma-separated string, which is
/// the shape an environment variable takes. An empty string is an empty list.
pub(super) fn deserialize_pathbuf_or_list<'de, D>(deserializer: D) -> Result<Vec<PathBuf>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    #[serde(expecting = "a list of paths, or one comma-separated string")]
    enum Repr {
        List(Vec<String>),
        Text(String),
    }
    Ok(match Repr::deserialize(deserializer)? {
        Repr::List(entries) => entries.into_iter().map(PathBuf::from).collect(),
        Repr::Text(text) if text.trim().is_empty() => Vec::new(),
        Repr::Text(text) => text
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(PathBuf::from)
            .collect(),
    })
}

/// Deserializes a string list from a list of strings, or from one comma-separated string, which is
/// the shape an environment variable takes. An empty string is an empty list.
pub(super) fn deserialize_string_or_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    #[serde(expecting = "a list of strings, or one comma-separated string")]
    enum Repr {
        List(Vec<String>),
        Text(String),
    }
    Ok(match Repr::deserialize(deserializer)? {
        Repr::List(entries) => entries,
        Repr::Text(text) if text.trim().is_empty() => Vec::new(),
        Repr::Text(text) => text
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(str::to_owned)
            .collect(),
    })
}

impl<P: ListenerPort> From<&AdvertisedAddressEntry<P>> for QualifiedAddress<P> {
    fn from(entry: &AdvertisedAddressEntry<P>) -> Self {
        QualifiedAddress {
            address: entry.address.clone(),
            location: entry.location.clone(),
        }
    }
}

/// Advertisement overrides for the control RPCs served on the fabric listener. Flattened into the
/// root options next to the fabric advertisement keys, and into the CLI overrides.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[cfg_attr(feature = "clap", derive(clap::Args))]
#[serde(rename_all = "kebab-case")]
pub struct ControlOptions {
    /// Hostname to advertise for control RPCs.
    ///
    /// Uses the shared fabric listener's actual port and TLS mode. If neither
    /// control override is set, uses the complete fabric advertised address.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "clap",
        arg(long, env = "RESTATE_CTRL_ADVERTISED_HOST", global = true)
    )]
    pub(super) ctrl_advertised_host: Option<AdvertisedHost>,

    /// Full address to advertise for control RPCs, including an external proxy.
    ///
    /// Takes precedence over the control advertised hostname. This changes only
    /// the advertisement; control RPCs continue to share the fabric listener.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "clap",
        arg(long, env = "RESTATE_CTRL_ADVERTISED_ADDRESS", global = true)
    )]
    pub(super) ctrl_advertised_address: Option<AdvertisedAddress<ControlPort>>,

    /// Control addresses for callers in specific locations, as `location@address` entries.
    ///
    /// Same shape and rules as the root `advertised-addresses`, in this node's order of
    /// preference. This is what tools such as `restatectl` use to reach a node from another
    /// network, for example `external@http://localhost:15122` for a node behind a published
    /// Docker Compose port. If unset, the entries of `advertised-addresses` are advertised for
    /// control as well, because control RPCs share the fabric listener. The environment variable
    /// and the flag take the entries comma-separated; the flag can also be repeated.
    ///
    /// Since v1.8.2
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_address_entries"
    )]
    // The environment variable is read by the configuration loader, not by clap, so that an
    // empty value means no list instead of one empty entry.
    #[cfg_attr(feature = "clap", arg(long, value_delimiter = ',', global = true))]
    pub(super) ctrl_advertised_addresses: Vec<AdvertisedAddressEntry<ControlPort>>,
}

/// TLS mode for fabric inter-node communication.
///
/// The modes are ordered for safe rolling enablement (and rollback): certificate
/// distribution is decoupled from advertising TLS, which is decoupled from
/// requiring it. Roll the cluster forward one step at a time:
/// `off` → `allow` → `prefer` → `require`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum TlsMode {
    /// TLS is disabled. Certificates are not loaded and the node behaves as if
    /// `[tls]` were absent. Allows staging the TLS configuration on all nodes
    /// before activating it.
    #[default]
    Off,
    /// Certificates are loaded; both TLS and plaintext connections are
    /// accepted, but the node still advertises a plaintext (`http://`)
    /// address. Peers that have not loaded TLS configuration yet can still
    /// connect to it — and it can be dialed by every node in the cluster.
    Allow,
    /// Both TLS and plaintext connections are accepted, and the node
    /// advertises an `https://` address so peers connect with TLS. Only move
    /// here once all nodes are at least in `allow` mode.
    Prefer,
    /// Only TLS connections are accepted; plaintext is rejected. Only move
    /// here once all nodes are in `prefer` mode.
    Require,
}

impl TlsMode {
    /// Certificates are loaded and the TLS acceptor/connector machinery is active.
    pub fn is_enabled(&self) -> bool {
        !matches!(self, TlsMode::Off)
    }

    /// The node advertises an `https://` fabric address.
    pub fn advertises_tls(&self) -> bool {
        matches!(self, TlsMode::Prefer | TlsMode::Require)
    }

    /// Plaintext connections are accepted alongside TLS.
    pub fn accepts_plaintext(&self) -> bool {
        !matches!(self, TlsMode::Require)
    }
}

/// Minimum TLS protocol version accepted or offered by a listener or client.
///
/// Since v1.9.0
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
pub enum TlsVersion {
    /// Allow TLS 1.2 and TLS 1.3 (default).
    #[default]
    #[serde(rename = "1.2")]
    V1_2,
    /// Require TLS 1.3 only.
    #[serde(rename = "1.3")]
    V1_3,
}

/// TLS configuration for fabric inter-node communication.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub struct FabricTlsOptions {
    /// TLS enforcement mode: `off`, `allow`, `prefer`, or `require`.
    /// Default: `off`. See [`TlsMode`] for the rolling-enablement sequence.
    #[serde(default)]
    pub mode: TlsMode,

    /// Minimum TLS protocol version (`"1.2"` or `"1.3"`). Default: `"1.2"`.
    ///
    /// Since v1.9.0
    #[serde(default)]
    pub min_version: TlsVersion,

    /// Path to the PEM-encoded server certificate.
    pub cert_file: PathBuf,

    /// Path to the PEM-encoded private key.
    pub key_file: PathBuf,

    /// Paths to PEM-encoded CA certificates for verifying peer certificates.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_pathbuf_or_list"
    )]
    pub ca_files: Vec<PathBuf>,

    /// Require clients to present a valid certificate (mTLS). Default: `false`.
    #[serde(default = "default_require_client_auth")]
    pub require_client_auth: bool,

    /// How often to reload certificates from disk. Default: `1m`.
    #[serde(default = "default_refresh_interval")]
    pub refresh_interval: NonZeroFriendlyDuration,

    /// Allowed subject names on peer certificates. After mTLS authentication
    /// succeeds, the peer certificate's Subject Common Name (CN) and Subject
    /// Alternative Names (DNS names and URIs) are checked against these patterns.
    /// Supports `*` glob wildcards (e.g., `spiffe://domain/*`, `restate-*`).
    ///
    /// Required when `require-client-auth` is `true`. Use `["*"]` to explicitly
    /// allow any authenticated peer (CA-only trust). An empty list is a
    /// configuration error to prevent accidental fail-open.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_string_or_list"
    )]
    pub allowed_subject_names: Vec<String>,
}

impl FabricTlsOptions {
    pub fn validate(&self) -> Result<(), anyhow::Error> {
        if !self.mode.is_enabled() {
            return Ok(());
        }
        if self.require_client_auth && self.allowed_subject_names.is_empty() {
            anyhow::bail!(
                "[tls] require-client-auth is true but allowed-subject-names is empty. \
                 Specify allowed patterns (e.g., [\"spiffe://domain/*\"]) or set [\"*\"] \
                 to explicitly allow any authenticated peer."
            );
        }
        if self.ca_files.is_empty() {
            anyhow::bail!(
                "[tls] TLS mode is enabled but ca-files is empty. Fabric TLS requires CA trust \
                 roots to verify peer certificates."
            );
        }
        Ok(())
    }

    pub fn validate_advertised_address<P: ListenerPort>(
        &self,
        address: &AdvertisedAddress<P>,
    ) -> anyhow::Result<()> {
        match self.mode {
            TlsMode::Off | TlsMode::Allow => Ok(()),
            TlsMode::Prefer => {
                let Some(uri) = address.uri() else {
                    warn!(
                        "Tls mode is set to prefer, while the advertised address is a unix socket. TLS is currently not supported for unix sockets."
                    );
                    return Ok(());
                };
                if uri.scheme() != Some(&http::uri::Scheme::HTTPS) {
                    warn!(
                        "Advertised address '{address}' is not HTTPS, but TLS is in 'prefer' mode. Nodes will attempt to connect to this node in plaintext instead."
                    );
                }
                Ok(())
            }
            TlsMode::Require => {
                let Some(uri) = address.uri() else {
                    bail!(
                        "Tls mode is set to required, while the advertised address is a unix socket. TLS is currently not supported for unix sockets."
                    );
                };
                if uri.scheme() != Some(&http::uri::Scheme::HTTPS) {
                    bail!(
                        "Advertised address '{address}' is not an HTTPS address, but TLS is in 'require' mode. Please either advertise an HTTPS address in the config or loosen the TLS mode."
                    );
                }
                Ok(())
            }
        }
    }
}

fn default_require_client_auth() -> bool {
    false
}

fn default_refresh_interval() -> NonZeroFriendlyDuration {
    NonZeroFriendlyDuration::from_secs_unchecked(60)
}

/// TLS configuration for an HTTP listener such as ingress or admin.
///
/// Since v1.9.0
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(default, rename_all = "kebab-case")]
pub struct ServerTlsOptions {
    /// TLS enforcement mode: `off`, `allow`, `prefer`, or `require`.
    ///
    /// Since v1.9.0
    #[serde(default)]
    pub mode: TlsMode,

    /// Minimum TLS protocol version (`"1.2"` or `"1.3"`). Inherits `[tls].min-version` when
    /// unset, or defaults to `"1.2"`.
    ///
    /// Since v1.9.0
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_version: Option<TlsVersion>,

    /// Path to the PEM-encoded server certificate. Inherited from `[tls]` when unset.
    ///
    /// Since v1.9.0
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_file: Option<PathBuf>,

    /// Path to the PEM-encoded private key. Inherited from `[tls]` when unset.
    ///
    /// Since v1.9.0
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_file: Option<PathBuf>,

    /// Paths to PEM-encoded CA certificates for verifying client certificates.
    /// Required when `require-client-auth` is true; never inherited from `[tls]`
    /// so fabric node certificates do not silently gain ingress/admin API access.
    ///
    /// Since v1.9.0
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_pathbuf_or_list"
    )]
    pub ca_files: Vec<PathBuf>,

    /// Require clients to present a valid certificate (mTLS). Default: `false`.
    ///
    /// Since v1.9.0
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub require_client_auth: bool,

    /// How often to reload certificates from disk. Default: `1m`.
    ///
    /// Since v1.9.0
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_interval: Option<NonZeroFriendlyDuration>,

    /// Allowed subject names on client certificates. Required when `require-client-auth` is
    /// true, and invalid otherwise. Supports `*` glob wildcards.
    ///
    /// Since v1.9.0
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_string_or_list"
    )]
    pub allowed_subject_names: Vec<String>,
}

impl ServerTlsOptions {
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }

    /// Resolves the effective TLS configuration of one listener, inheriting only the certificate
    /// material from `shared` (`[tls]`). Client authentication and its allow-list are never
    /// inherited, so an ingress/admin listener cannot silently start requiring or trusting
    /// clients because the fabric section does.
    pub fn resolve(
        &self,
        section: &str,
        shared: Option<&FabricTlsOptions>,
    ) -> anyhow::Result<Option<ResolvedServerTlsOptions>> {
        if !self.mode.is_enabled() {
            return Ok(None);
        }
        let cert_file = self
            .cert_file
            .clone()
            .or_else(|| shared.map(|shared| shared.cert_file.clone()))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "[{section}] TLS mode is '{:?}' but cert-file is not set, and [tls] does not \
                     provide one.",
                    self.mode
                )
            })?;
        let key_file = self
            .key_file
            .clone()
            .or_else(|| shared.map(|shared| shared.key_file.clone()))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "[{section}] TLS mode is '{:?}' but key-file is not set, and [tls] does not \
                     provide one.",
                    self.mode
                )
            })?;
        if self.require_client_auth && self.allowed_subject_names.is_empty() {
            anyhow::bail!(
                "[{section}] require-client-auth is true but allowed-subject-names is empty. \
                 Specify allowed patterns or set [\"*\"] to explicitly allow any authenticated \
                 client."
            );
        }
        if !self.require_client_auth && !self.allowed_subject_names.is_empty() {
            anyhow::bail!(
                "[{section}] allowed-subject-names is set but require-client-auth is false. \
                 Set require-client-auth = true or remove allowed-subject-names."
            );
        }
        let ca_files = if self.require_client_auth {
            if self.ca_files.is_empty() {
                anyhow::bail!(
                    "[{section}] require-client-auth is true but ca-files is empty. \
                     Configure ca-files explicitly on [{section}] (it is not inherited from [tls])."
                );
            }
            self.ca_files.clone()
        } else {
            Vec::new()
        };
        Ok(Some(ResolvedServerTlsOptions {
            mode: self.mode,
            min_version: self
                .min_version
                .or_else(|| shared.map(|shared| shared.min_version))
                .unwrap_or_default(),
            cert_file,
            key_file,
            ca_files,
            require_client_auth: self.require_client_auth,
            refresh_interval: self
                .refresh_interval
                .unwrap_or_else(default_refresh_interval),
            allowed_subject_names: self.allowed_subject_names.clone(),
        }))
    }
}

/// A listener's TLS configuration with every value resolved, ready to be loaded from disk.
#[derive(Debug, Clone)]
pub struct ResolvedServerTlsOptions {
    pub mode: TlsMode,
    pub min_version: TlsVersion,
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_files: Vec<PathBuf>,
    pub require_client_auth: bool,
    pub refresh_interval: NonZeroFriendlyDuration,
    pub allowed_subject_names: Vec<String>,
}

impl ResolvedServerTlsOptions {
    pub fn validate_advertised_address<P: ListenerPort>(
        &self,
        address: &AdvertisedAddress<P>,
    ) -> anyhow::Result<()> {
        match self.mode {
            TlsMode::Off | TlsMode::Allow => Ok(()),
            TlsMode::Prefer => {
                let Some(uri) = address.uri() else {
                    warn!(
                        "Tls mode is set to prefer, while the advertised address is a unix socket. TLS is currently not supported for unix sockets."
                    );
                    return Ok(());
                };
                if uri.scheme() != Some(&http::uri::Scheme::HTTPS) {
                    warn!(
                        "Advertised address '{address}' is not HTTPS, but TLS is in 'prefer' mode. Clients will connect to this listener in plaintext instead."
                    );
                }
                Ok(())
            }
            TlsMode::Require => {
                let Some(uri) = address.uri() else {
                    anyhow::bail!(
                        "Tls mode is set to required, while the advertised address is a unix socket. TLS is currently not supported for unix sockets."
                    );
                };
                if uri.scheme() != Some(&http::uri::Scheme::HTTPS) {
                    anyhow::bail!(
                        "Advertised address '{address}' is not an HTTPS address, but TLS is in 'require' mode. Please either advertise an HTTPS address in the config or loosen the TLS mode."
                    );
                }
                Ok(())
            }
        }
    }
}

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct CommonOptions {
    /// Defines the roles which this Restate node should run, by default the node
    /// starts with all roles.
    #[cfg_attr(
        feature = "schemars",
        schemars(schema_with = "schema::enumset_role_schema")
    )]
    pub roles: EnumSet<Role>,

    /// # Node Name
    ///
    /// Unique name for this node in the cluster. The node must not change unless
    /// it's started with empty local store. It defaults to the node's hostname.
    pub(super) node_name: Option<String>,

    #[serde(flatten)]
    pub(super) fabric_listener_options: ListenerOptions<FabricPort>,

    /// Control RPC advertised address overrides. Default to the fabric advertised address.
    ///
    /// Since v1.8.2
    #[serde(flatten)]
    pub(super) control: ControlOptions,

    /// # Advertised addresses for callers in specific locations
    ///
    /// Fabric addresses that callers use instead of `advertised-address`, in this node's order of
    /// preference. An entry `location@address` is for the callers whose own location starts with
    /// `location`, written like `location` as `region` or `region.zone`; a bare `address` is for
    /// every caller. A caller takes the first entry it can use at the closest location, then an
    /// entry for every caller, and only then `advertised-address`, which stays what older Restate
    /// versions read and must remain reachable from every node. Use this for nodes that reach
    /// each other through different networks, such as a private address within a zone; tools
    /// reach nodes through `ctrl-advertised-addresses`.
    ///
    /// Entries use a scheme this node serves on the fabric port: `http`, `https` or `unix:`. An
    /// address may be just `host` or `host:port`; it then defaults to `http` and the default
    /// port of this listener, so `us-east1.az1@10.1.7.3` is enough for a private zone address.
    /// A list holds at most 8 entries and one address per scheme at each location, since a
    /// caller takes one entry and never retries on another; its entries follow the `[tls]` mode
    /// rules that apply to `advertised-address`. The environment variable takes the entries
    /// comma-separated.
    ///
    /// Since v1.8.2
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_address_entries"
    )]
    pub(super) advertised_addresses: Vec<AdvertisedAddressEntry<FabricPort>>,

    /// # TLS Configuration
    ///
    /// Optional TLS/mTLS configuration for inter-node fabric communication.
    /// When set, the fabric port uses TLS for both inbound and outbound connections.
    /// Without this section, fabric communication remains plaintext (default behavior).
    ///
    /// Since v1.7.3
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    tls: Option<FabricTlsOptions>,

    /// # Node Location
    ///
    /// Setting the location allows Restate to form a tree-like cluster topology.
    /// The value is written in the format of "region[.zone]" to assign this node
    /// to a specific region, or to a zone within a region.
    ///
    /// The value of region and zone is arbitrary but whitespace and `.` are disallowed.
    ///
    ///
    /// NOTE: It's _strongly_ recommended to not change the node's location string after
    /// its initial registration. Changing the location may result in data loss or data
    /// inconsistency if `log-server` is enabled on this node.
    ///
    /// When this value is not set, the node is considered to be in the _default_ location.
    /// The _default_ location means that the node is not assigned to any specific region or zone.
    ///
    /// Examples
    /// - `us-west` -- the node is in the `us-west` region.
    /// - `us-west.a1` -- the node is in the `us-west` region and in the `a1` zone.
    /// - `` -- [default] the node is in the default location
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    #[builder(setter(strip_option))]
    location: Option<NodeLocation>,

    /// If set, the node insists on acquiring this node ID.
    pub force_node_id: Option<PlainNodeId>,

    /// # Cluster name
    ///
    /// A unique identifier for the cluster. All nodes in the same cluster should
    /// have the same.
    cluster_name: String,

    /// Reject requests on ingress and admin listeners whose target cluster does not match our own name
    /// with a 421 Misdirected Request.
    ///
    /// Since v1.8.2
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub reject_misdirected_requests: bool,

    /// # Auto cluster provisioning
    ///
    /// If true, then this node is allowed to automatically provision as a new cluster.
    /// This node *must* have an admin role and a new nodes configuration will be created that includes this node.
    ///
    /// auto-provision is allowed by default in development mode and is disabled if restate-server runs with `--production` flag
    /// to prevent cluster nodes from forming their own clusters, rather than forming a single cluster.
    ///
    /// Use `restatectl` to provision the cluster/node if automatic provisioning is disabled.
    ///
    /// This can also be explicitly disabled by setting this value to false.
    ///
    /// Default: true
    pub auto_provision: bool,

    /// The working directory which this Restate node should use for relative paths. The default is
    /// `restate-data` under the current working directory.
    #[builder(setter(strip_option))]
    pub(super) base_dir: Option<PathBuf>,

    pub metadata_client: MetadataClientOptions,

    /// # Partitions
    ///
    /// Number of partitions that will be provisioned during initial cluster provisioning.
    /// partitions are the logical shards used to process messages.
    ///
    /// Cannot be higher than `65535` (You should almost never need as many partitions anyway)
    ///
    /// NOTE 1: This config entry only impacts the initial number of partitions, the
    /// value of this entry is ignored for provisioned nodes/clusters.
    ///
    /// Default: 24
    pub default_num_partitions: u16,

    /// # Default replication factor
    ///
    /// Configures the global default replication factor to be used by the the system.
    ///
    /// Note that this value only impacts the cluster initial provisioning and will not be respected after
    /// the cluster has been provisioned.
    ///
    /// To update existing clusters use the `restatectl` utility.
    #[serde_as(as = "crate::replication::ReplicationPropertyFromTo")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub default_replication: ReplicationProperty,

    /// # Shutdown grace timeout
    ///
    /// This timeout is used when shutting down the various Restate components to drain all the internal queues.
    pub shutdown_timeout: NonZeroFriendlyDuration,

    /// # Default async runtime thread pool
    ///
    /// Size of the default thread pool used to perform internal tasks.
    /// If not set, it defaults to the number of CPU cores.
    #[builder(setter(strip_option))]
    default_thread_pool_size: Option<u32>,

    /// # Default async runtime thread stack size
    ///
    /// Stack size of the worker threads of the default async runtime.
    /// If not set, it defaults to tokio's default stack size.
    ///
    /// Since v1.7.1
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(setter(strip_option))]
    pub default_thread_stack_size: Option<NonZeroByteCount>,

    #[serde(flatten)]
    pub tracing: TracingOptions,

    /// # Logging Filter
    ///
    /// Log filter configuration. Can be overridden by the `RUST_LOG` environment variable.
    /// Check the [`RUST_LOG` documentation](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html) for more details how to configure it.
    pub log_filter: String,

    /// # Logging format
    ///
    /// Format to use when logging.
    pub log_format: LogFormat,

    /// # Disable ANSI in log output
    ///
    /// Disable ANSI terminal codes for logs. This is useful when the log collector doesn't support processing ANSI terminal codes.
    pub log_disable_ansi_codes: bool,

    /// Address to bind for the tokio-console tracing subscriber. If unset and restate-server is
    /// built with tokio-console support, it'll listen on `[::]:6669`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub tokio_console_bind_address: Option<BindAddress<TokioConsolePort>>,

    #[serde(
        flatten,
        // can't use `with=prefix_tokio_console` since it clashes with Schemars
        serialize_with = "prefix_tokio_console::serialize",
        deserialize_with = "prefix_tokio_console::deserialize"
    )]
    tokio_console_listener_options: ListenerOptions<TokioConsolePort>,

    // todo: remove in Restate v1.8
    #[serde(flatten, skip_serializing)]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    #[deprecated(since = "1.7.0", note = "Moved to `worker.invoker.service-client`")]
    pub(crate) service_client: DeprecatedServiceClientOptions,

    /// Disable prometheus metric recording and reporting. Default is `false`.
    pub disable_prometheus: bool,

    /// Storage high priority thread pool
    ///
    /// This configures the restate-managed storage thread pool for performing
    /// high-priority or latency-sensitive storage tasks when the IO operation cannot
    /// be performed on in-memory caches.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_high_priority_bg_threads: Option<NonZeroUsize>,

    /// Storage low priority thread pool
    ///
    /// This configures the restate-managed storage thread pool for performing
    /// low-priority or latency-insensitive storage tasks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_low_priority_bg_threads: Option<NonZeroUsize>,

    /// Storage lifecycle thread pool
    ///
    /// This configures the restate-managed storage thread pool for performing
    /// lifecycle and maintenance tasks on storage, separately from the high and
    /// low priority pools. Defaults to 8. Changes require a restart.
    ///
    /// Since v1.8.2
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_lifecycle_bg_threads: Option<NonZeroUsize>,

    /// # Total memory limit for this process
    ///
    /// This is intended to be determined automatically on Linux based on the cgroup limit,
    /// and is used to emit warning logs if other memory limits are set too close to it.
    #[serde_as(as = "Option<NonZeroByteCount>")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub process_total_memory_size: Option<NonZeroUsize>,

    /// # Rocksdb global disk write rate limiter
    ///
    /// This lets Rocksdb calibrates its IO operations to make the best use out of
    /// the available IO bandwidth of the underlying storage device. By default, Rocksdb
    /// auto-tunes the rate according to the actual background IO workload and uses this
    /// value as an upper bound; see `rocksdb-write-rate-limiter-mode`.
    ///
    /// You can use a tool like `fio` to measure the actual IO bandwidth of your storage
    /// device (use block size of 64k, direct IO, and iodepth of 32 across 4 jobs to get a
    /// reasonable estimate).
    ///
    /// For instance, consider the output of the following command:
    ///
    /// ```text
    /// fio --name=c --directory=/restate-data --rw=write --bs=1m --size=8g --numjobs=4 --direct=1 --group_reporting
    /// ...
    ///   WRITE: bw=601MiB/s (630MB/s), 601MiB/s-601MiB/s (630MB/s-630MB/s), io=32.0GiB (34.4GB), run=54560-54560msec
    /// ```
    ///
    /// The default value assumes a fast NVMe with bandwidth of 7GiB (per second).
    pub rocksdb_max_write_rate_per_second: NonZeroByteCount,

    /// # Rocksdb write rate limiter mode
    ///
    /// How the global write rate limiter applies `rocksdb-max-write-rate-per-second`.
    ///
    /// Takes effect on restart.
    ///
    /// Since v1.8.0
    pub rocksdb_write_rate_limiter_mode: RocksDbWriteRateLimiterMode,

    /// # Total memory limit for rocksdb caches and memtables.
    ///
    /// This includes memory for uncompressed block cache and all memtables by all open databases.
    ///
    /// The minimum supported is 256 MiB. Any value below this will be sanitized automatically to 256 MiB.
    rocksdb_total_memory_size: NonZeroByteCount,

    /// # Rocksdb total memtable size ratio
    ///
    /// The memory size used across all memtables (ratio between 0.1 to 1.0). This
    /// limits how much memory memtables can eat up from the value in rocksdb-total-memory-limit.
    ///
    /// The remaining memory will be dedicated to the block cache.
    ///
    /// This value will be sanitized to 1.0 if outside the valid bounds.
    rocksdb_total_memtables_ratio: f32,

    /// # Rocksdb Low Priority Background Threads
    ///
    /// The number of threads to reserve to lower priority Rocksdb background tasks.
    ///
    /// Defaults to the remaining CPU cores not used by high-priority rocksdb threads
    ///
    /// Since v1.7.0 (renamed from `rocksdb-bg-threads`)
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_low_priority_threads: Option<NonZeroU32>,

    /// # Rocksdb High Priority Background Threads
    ///
    /// The number of threads to reserve to high priority Rocksdb background tasks.
    ///
    /// Defaults to 1/4 of the number of CPU cores.
    ///
    /// Since v1.7.0 (renamed from `rocksdb-high-priority-bg-threads`)
    #[serde(skip_serializing_if = "Option::is_none")]
    rocksdb_high_priority_threads: Option<NonZeroU32>,

    /// # Rocksdb performance statistics level
    ///
    /// Defines the level of PerfContext used internally by rocksdb. Default is `enable-count`
    /// which should be sufficient for most users. Note that higher levels incur a CPU cost and
    /// might slow down the critical path.
    pub rocksdb_perf_level: PerfStatsLevel,

    /// RocksDb base settings and memory limits that get applied on every database
    #[serde(flatten)]
    pub rocksdb: RocksDbOptions,

    /// # Metadata update interval
    ///
    /// The idle time after which the node will check for metadata updates from metadata store.
    /// This helps the node detect if it has been operating with stale metadata for extended period
    /// of time, primarily because it didn't interact with other peers in the cluster during that
    /// period.
    pub metadata_update_interval: NonZeroFriendlyDuration,

    /// # Timeout for metadata peer-to-peer fetching
    ///
    /// When a node detects that a new metadata version exists, it'll attempt to fetch it from
    /// its peers. After this timeout duration has passed, the node will attempt to fetch the
    /// metadata from metadata store as well. This is to ensure that the nodes converge quickly
    /// while reducing the load on the metadata store.
    pub metadata_fetch_from_peer_timeout: NonZeroFriendlyDuration,

    /// # Network error retry policy
    ///
    /// The retry policy for network related errors
    pub network_error_retry_policy: RetryPolicy,

    /// # Initialization timeout
    ///
    /// The timeout until the node gives up joining a cluster and initializing itself.
    pub initialization_timeout: NonZeroFriendlyDuration,

    /// # Disable telemetry
    ///
    /// Restate uses Scarf to collect anonymous usage data to help us understand how the software is being used.
    /// You can set this flag to true to disable this collection. It can also be set with the environment variable DO_NOT_TRACK=1.
    pub disable_telemetry: bool,

    /// # Disable the config table
    ///
    /// Disables the `config` SQL table, which exposes the node's running
    /// configuration via SQL queries. Evaluated when a query session is created;
    /// existing sessions retain their original table visibility.
    ///
    /// Since v1.7.1
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disable_config_sql_table: bool,

    /// Options of gossip-based failure detector
    #[serde(flatten)]
    pub gossip: GossipOptions,

    /// # HLC maximum drift
    ///
    /// Restate uses an internal hybrid-logical-clock (HLC) to track causality between
    /// different nodes in the cluster. This requires that the wall clock of all nodes
    /// of the cluster to be synchronized (i.e. with NTP/PTP). This configuration option
    /// allows you to configure the maximum allowed drift between nodes before the node
    /// starts rejecting requests. The default value is `5000ms` which is sufficiently
    /// large to cover the majority of cases.
    ///
    /// However, cluster operators may prefer to reduce this value (e.g. to `1000ms`) if
    /// they trust the clock synchronization between nodes to be reliable.
    ///
    /// Setting this value to `0` disables the drift check entirely. This is not recommended
    /// unless you are trying to recover a cluster from previous synchronization-related issues.
    #[serde(default)]
    hlc_max_drift: FriendlyDuration,

    /// # Schema compression level
    ///
    /// Zstandard (zstd) compression level for schema data. It always applies
    /// to schema updates sent between nodes. It applies to stored schemas only
    /// when `experimental-enable-schema-bilrost-encoding` is enabled.
    ///
    /// Default level is 1. Higher values (up to `19`) produce smaller output
    /// but use more CPU on every schema change. Negative values select zstd's
    /// faster, lower-ratio modes.
    /// Values outside `-22..=19` are clamped to that range. Changing this
    /// setting does not affect data that has already been written, and data
    /// written at any level can be read by all nodes.
    ///
    /// Since v1.8.2
    #[serde(
        default = "default_compression_level",
        skip_serializing_if = "is_default_compression_level"
    )]
    schema_compression_level: i32,

    #[serde(flatten)]
    pub experimental: Experimental,
}

const fn default_compression_level() -> i32 {
    1
}

fn is_default_compression_level(lvl: &i32) -> bool {
    *lvl == default_compression_level()
}

/// Declares the [`Experimental`] feature-flag struct from a list of feature names.
///
/// Each entry is a bare identifier (optionally preceded by doc comments / attributes) inside
/// `experimental! { ... }`. For a feature `foo` the macro generates:
/// - a `experimental_enable_foo: bool` field on [`Experimental`] — this is the on-disk /
///   JSON-schema name, so the configuration schema always exposes flags as
///   `experimental_enable_<feature>`;
/// - `Experimental::is_foo_enabled()` and `Experimental::set_foo(enable)` accessors;
/// - an entry in [`Experimental::features`] keyed on the bare name `"foo"` (without the
///   `experimental_enable_` prefix), which is what is surfaced through the admin `/version` API.
///
/// Adding a new experimental flag is therefore a one-line change at the invocation site below:
/// no other code needs to be touched for the flag to show up in `/version`.
macro_rules! experimental {
    (@gen_struct [] -> [$($body:tt)*]) => {
        #[derive(Debug, Clone, Default, Serialize, Deserialize)]
        #[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
        #[cfg_attr(feature = "schemars", schemars(default))]
        #[serde(rename_all = "kebab-case")]
        pub struct Experimental {
            $($body)*
        }
    };
    (@gen_struct [$(#[$($attrss:meta)*])* $feat:ident $(, $($tail:tt)*)?] -> [$($body:tt)*]) => {
        paste!{
            experimental!(@gen_struct [$($($tail)*)?] -> [
                $($body)*

                $(#[$($attrss)*])*
                #[cfg_attr(feature = "schemars", schemars(skip))]
                #[serde(skip_serializing_if = "std::ops::Not::not", default)]
                [<experimental_enable_ $feat>]: bool,
            ]);
        }
    };
    (@gen_features [] -> [$($field:ident)*]) => {
        impl Experimental {
            pub fn features(&self) -> std::collections::HashMap<std::borrow::Cow<'static, str>, bool> {
                let mut map = std::collections::HashMap::default();
                $(
                    paste!{
                        map.insert(std::borrow::Cow::Borrowed(stringify!($field)), self.[<experimental_enable_ $field>]);
                    }
                )*
                map
            }
        }
    };
    (@gen_features [$(#[$($attrss:meta)*])* $feat:ident $(, $($tail:tt)*)?] -> [$($acc:ident)*]) => {
        experimental!(@gen_features [$($($tail)*)?] -> [$($acc)* $feat]);
    };
    (@gen_getters [] -> [$($field:ident)*]) => {
        impl Experimental {
            $(
                paste!{
                    pub fn [<is_ $field _enabled>](&self) -> bool {
                        self.[<experimental_enable_ $field>]
                    }

                    pub fn [<set_ $field>](&mut self, enable: bool) {
                        self.[<experimental_enable_ $field>] = enable;
                    }
                }
            )*
        }
    };
    (@gen_getters [$(#[$($attrss:meta)*])* $feat:ident $(, $($tail:tt)*)?] -> [$($acc:ident)*]) => {
        experimental!(@gen_getters [$($($tail)*)?] -> [$($acc)* $feat]);
    };


    {$($tokens:tt)*} => {
        experimental!(@gen_struct [$($tokens)*] -> []);
        experimental!(@gen_features [$($tokens)*] -> []);
        experimental!(@gen_getters [$($tokens)*] -> []);
    };
}

// List of experimental features. Add a new identifier below to introduce a flag; the
// `experimental!` macro will generate the `experimental_enable_<name>` config field, the
// `is_<name>_enabled()` / `set_<name>()` accessors, and the entry exposed (under the bare
// name, without the `experimental_enable_` prefix) by the admin `/version` API.
experimental! {
    /// # Default to query engine V2
    ///
    /// Every node runs the experimental distributed query engine (V2) next to
    /// the default one (V1), and admin `/query` requests select it with the
    /// header `X-Restate-Query-Engine: v2`. This option makes V2 the engine for
    /// queries that don't select one: admin `/query` requests without an
    /// `X-Restate-Query-Engine` header, which includes the `restate` CLI's
    /// commands, and the queries `restatectl` sends to the cluster controller,
    /// from `restatectl sql` without `--engine` and from its preview `status`,
    /// `partitions list` and `logs list`, and the node's own queries, such as
    /// the check whether the statistics tables are shown. An explicit `v1` or
    /// `v2` still wins. Read when the node starts; restart to change it.
    ///
    /// Enable it only once every node runs v1.8.2 or newer: V2 runs parts of a
    /// query on other nodes, and a query fails on a node too old to run them.
    /// V2 serves most but not all of V1's tables; query the others with
    /// `X-Restate-Query-Engine: v1`. V2 doesn't bound the bytes of a batch yet: a
    /// query over large rows, such as big journal entries or state values, can
    /// fail when a batch exceeds `networking.message-size-limit`.
    ///
    /// Since v1.8.2
    query_engine_v2_default,

    /// # Operator-level query tables
    ///
    /// Lets admin `/query` requests with the header `X-Restate-Query-Level:
    /// operator` query the cluster tables, except `config`. Off by default; while
    /// off, the header is ignored. Applies to both query engines. Read when the
    /// admin service starts; restart to change it.
    ///
    /// Since v1.8.2
    query_operator_tables,

    /// # The `sys_most_active_targets` table
    ///
    /// Shows the `sys_most_active_targets` SQL table, the services and keys with
    /// the most actions in each partition. Its columns may still change while
    /// this option exists. Applies to both query engines, and to the sessions
    /// created after it changes.
    ///
    /// Since v1.8.2
    most_active_targets_table,

    /// # AWS-to-GCP workload identity federation
    ///
    /// Allows registering deployments that authenticate through a Google workload identity
    /// provider. Deployment metadata written while this is enabled is not understood by Restate
    /// v1.7, so enabling it makes rollback to v1.7 unsafe.
    ///
    /// Since v1.8.0
    gcp_workload_identity_federation,

    /// # Migrate the unscoped promise table into its scoped variant
    ///
    /// When enabled, partition stores migrate every entry of the legacy unscoped
    /// promise table into its scoped variant (with `scope = None`)
    /// on open, and route all subsequent promise reads and writes through
    /// the scoped tables.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version that
    /// did not yet recognize the resulting on-disk schema version.
    ///
    /// Since v1.7.9
    scoped_promise_table_migration,

    /// # Migrate the unscoped state table into its scoped variant
    ///
    /// When enabled, partition stores migrate every entry of the legacy unscoped
    /// state table into its scoped variant (with `scope = None`)
    /// on open, and route all subsequent promise reads and writes through
    /// the scoped tables.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version that
    /// did not yet recognize the resulting on-disk schema version.
    ///
    /// Since v1.7.9
    scoped_state_table_migration,

    /// # Enables Kafka header support for scoped invocations
    ///
    /// When enabled, Kafka subscriptions read `x-restate-scope` and
    /// `x-restate-limit-key` record headers to drive vqueue scope and
    /// hierarchical limit-key routing.
    ///
    /// Since v1.7.0
    kafka_scope,

    /// Apply completion and journal retention when terminating a preflight invocation.
    ///
    /// Also enabled automatically when a partition's existing or proposed minimum Restate
    /// version is v1.7.8 or newer. Once enabled, it stays enabled even if this option is removed.
    ///
    /// Automatic enablement happens at leader election and depends on the elected replica's
    /// storage history. Stores initialized empty on v1.8.0 or newer already qualify, as do
    /// stores with indexes enabled. Upgrading an existing store alone need not enable it.
    /// For a uniform rollout, enable this option on every worker and restart the workers so
    /// each partition elects a leader with it enabled. All workers must run v1.7.8 or newer.
    ///
    /// Since v1.7.8
    preflight_invocation_termination_retention,

    /// # Asynchronous VQueue refills
    ///
    /// Moves VQueue storage refills to Tokio's blocking thread pool when the required data is not
    /// already cached by RocksDB.
    ///
    /// Since v1.7.9
    vqueues_async_refill,

    /// # Use bilrost encoding for schemas
    ///
    /// When enabled, schema metadata and schema updates written to the
    /// partition log use zstd compressed bilrost encoding instead of the
    /// default flexbuffers. Nodes older than v1.8.0 cannot read either,
    /// so only enable once all nodes run v1.8.0 or newer.
    ///
    /// This switch is one-way: the first schema change made while this
    /// option is enabled (e.g. registering a deployment) moves the cluster
    /// to bilrost permanently. Disabling the option afterwards does not
    /// switch back to flexbuffers.
    ///
    /// This will be default from v1.9.0
    ///
    /// TODO(v1.9): Remove this experimental option after new schemas default to Bilrost and schema
    /// updates enable it unconditionally. Keep the schema's persisted coordination marker until
    /// v1.10 (to support rolling back from v1.9 to v1.8).
    ///
    /// Since v1.8.0
    schema_bilrost_encoding,

    /// # Enable cleanup of obsolete VQueue metadata
    ///
    /// Enabling this is safe and is recommended if the cluster nodes run
    /// restate >= v1.7.10.
    ///
    /// The cleanup is enabled unconditionally from v1.9.0.
    ///
    /// Since v1.7.10
    vqueue_obsolete_cleanup,

    /// # Enables the new invocation::Source::Ingestion
    ///
    /// This new source can be set by the ingestion API.
    ///
    /// Since v1.8.0
    invocation_source_ingestion,

    /// # Remove state mutations with inconsistent ids
    ///
    /// Before v1.8.0, replicas could store the same state mutation under different ids. When
    /// enabled, partitions remove all state mutations that are still pending, so that all
    /// replicas store state mutations under the same ids again.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.0.
    ///
    /// Since v1.8.0
    inconsistent_state_mutation_cleanup,

    /// # Record signals sent to invocations that haven't started yet
    ///
    /// When enabled, signals (e.g. awakeable completions) sent to scheduled or inboxed
    /// invocations are recorded in their journal and delivered once the invocation starts,
    /// instead of being discarded.
    ///
    /// Only enable once all nodes run v1.8.1 or newer. Once a partition has enabled it, it stays
    /// enabled even if this option is removed.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.1.
    ///
    /// Since v1.8.1
    preflight_signal_recording,

    /// # Track the byte offsets of partitions
    ///
    /// When enabled, partitions track how far they have applied their log and written their
    /// partition store in bytes, next to their applied LSN. A partition turns them on when it
    /// next elects a leader with this option enabled. Any leader turns them on regardless of this
    /// option once the partition requires v1.8.2 anyway, for example for indexes, and leaders
    /// running v1.9.0 or newer once every worker node in the cluster runs v1.9.0 or newer.
    ///
    /// Only enable once all nodes run v1.8.2 or newer. Once a partition has enabled it, it stays
    /// enabled even if this option is removed.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.
    ///
    /// Since v1.8.2
    byte_offsets,

    /// # Record vqueue entries' lifecycle more precisely
    ///
    /// When enabled, every run of a vqueue entry records `started`, so that a paused or suspended
    /// entry comes back with its latest attempt's status instead of an earlier one such as
    /// `backing-off`, and an invocation's entry enters Finished at the invocation's completion
    /// time instead of the completing record's time. A partition turns this on when it next
    /// elects a leader with this option enabled. Any leader turns it on regardless of this option
    /// once the partition requires v1.8.2 anyway, for example for byte offsets or indexes, and leaders
    /// running v1.9.0 or newer once every worker node in the cluster runs v1.9.0 or newer.
    ///
    /// Only enable once all nodes run v1.8.2 or newer. Once a partition has enabled it, it stays
    /// enabled even if this option is removed.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.
    ///
    /// TODO(v1.9): Remove this option. From v1.9.0, leaders turn the feature on by themselves once
    /// every worker node runs v1.9.0 or newer.
    ///
    /// Since v1.8.2
    vq_lifecycle_refined,

    /// # Retire journal v1
    ///
    /// When enabled, partitions remove all data stored in journal v1, the journal format of
    /// deployments that use a service protocol version older than V4. Invocations that haven't
    /// completed yet are **killed** if they are pinned to such a deployment, or if they still
    /// store their input in journal v1 because they were started before v1.7.0 and haven't run on
    /// a deployment since. Completed invocations keep their result but lose their journal. A
    /// partition retires journal v1 the next time a leader is elected on a node with this option.
    /// Leaders running v1.9.0 or newer retire it regardless of this option, once every worker
    /// node in the cluster runs v1.9.0 or newer.
    ///
    /// Only enable once all nodes run v1.8.2 or newer. Once a partition has retired journal v1,
    /// it stays retired even if this option is removed.
    ///
    /// Once enabled, you **cannot** roll back to a Restate-server version older than v1.8.2.
    ///
    /// Since v1.8.2
    retire_journal_v1,

    /// # Evenly spaced partition-key buckets for unscoped services
    ///
    /// When enabled while the cluster is provisioned, idempotent invocations of unscoped
    /// services and ingestion API invocations are spread evenly across partitions. The setting only
    /// takes effect at provisioning time: enabling or disabling it on an already provisioned
    /// cluster has no effect.
    ///
    /// A cluster provisioned with this option **cannot** be rolled back to a Restate-server
    /// version older than v1.8.2.
    ///
    /// This will be the default for newly provisioned clusters from v1.9.0.
    ///
    /// TODO(v1.9): Add `ClusterFeature::EvenlySpacedServiceBuckets` to
    /// `ClusterFeature::default_features()` and remove this option.
    ///
    /// Since v1.8.2
    evenly_spaced_service_buckets,

    /// # Remove orphaned active VQueue markers on startup
    ///
    /// Escape hatch for partitions that fail to start because an active vqueue has no
    /// metadata. When enabled, such orphaned markers are removed (and logged) while the
    /// partition starts instead of failing the start. The removal is durable once the
    /// partition has started, so the option can be disabled again afterwards. If the error
    /// reappears later, enable the option again. Only enable this if a partition is stuck on
    /// this error.
    ///
    /// Since v1.8.2
    vqueue_orphaned_active_marker_removal,

    /// # Indexes
    ///
    /// Builds and maintains the indexes and statistics of each partition, and lets
    /// queries read them:
    ///
    /// - **On workers**, each partition maintains the VQueue entry indexes (such as
    ///   entries newest created first, or by status) and the status gauges behind
    ///   the statistics tables, once it has fully migrated its invocations to
    ///   VQueues. It then counts and indexes the entries written from then on, and
    ///   backfills the entries that existed before in the background;
    ///   `restate.cluster.registry` shows each one's progress. Turning the option
    ///   off drops all of them when each partition next starts, and turning it on
    ///   again builds them from scratch. Dropping or rebuilding indexes does not delete
    ///   invocations or VQueue entries.
    /// - **On a query coordinator**, the V2 planner reads the entry indexes where
    ///   they are complete, unless `admin.query-engine.disable-index-reads` is set,
    ///   and both engines show the statistics tables (`sys_service_stats`,
    ///   `sys_deployment_stats`, `sys_virtual_object_stats`, `sys_scope_stats`). Their queries fail
    ///   until the statistics are complete on every partition. Only new query
    ///   sessions see a change.
    ///
    /// Only enable once all workers run v1.8.2 or newer. Enabling this option raises each local
    /// partition store's minimum Restate version to v1.8.2. When that worker next leads a
    /// partition, the minimum applies to all replicas of that partition, including workers
    /// where this option is off. Older replicas cannot continue processing that partition.
    /// The minimum remains after the option is turned off, so those replicas cannot be rolled
    /// back to an older version.
    ///
    /// Leader election also automatically enables preflight invocation termination retention
    /// and refined VQueue lifecycle tracking for that partition. These remain enabled after
    /// this option is turned off.
    ///
    /// Since v1.8.2
    indexes,

    /// # Enables service protocol v8
    ///
    /// Set to `true` to enable the experimental service protocol v8,
    /// adding support for reading state without recording it in the journal.
    ///
    /// Only enable once all nodes run v1.8.2 or newer. Once enabled, you **cannot** roll back to a
    /// Restate-server version older than v1.8.2, as in-flight invocations might be pinned to v8.
    ///
    /// Since v1.8.2
    protocol_v8,

    /// # Write large journal entries into the blob table
    ///
    /// Large invocation outputs (the journal's `Output` entry) are stored in the blob table
    /// instead of the journal.
    ///
    /// It only affects local storage, so nodes can enable it independently. However, partition
    /// snapshots taken where it's enabled can only be restored by v1.8.2 or newer, so only enable
    /// it once all nodes run v1.8.2 or newer. Once a partition store has enabled it, it stays
    /// enabled even if this option is turned off, including on stores restored from its
    /// snapshots, and you **cannot** roll back to a Restate-server version older than v1.8.2.
    ///
    /// Since v1.8.2
    write_blob_table,
}

serde_with::with_prefix!(pub prefix_tokio_console "tokio_console_");

#[cfg(feature = "schemars")]
pub(crate) mod schema {
    use super::*;

    pub fn enumset_role_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        // EnumSet<Role> serializes as an array of Role values
        generator.subschema_for::<Vec<Role>>()
    }
}

impl CommonOptions {
    pub fn fabric_listener_options(&self) -> &ListenerOptions<FabricPort> {
        &self.fabric_listener_options
    }

    /// The fabric TLS options, unless TLS is disabled (section absent or
    /// `mode = "off"`). Use this instead of accessing `tls` directly so that
    /// `off` behaves exactly like an absent section.
    pub fn fabric_tls(&self) -> Option<&FabricTlsOptions> {
        self.tls.as_ref().filter(|t| t.mode.is_enabled())
    }

    pub fn fabric_tls_mut(&mut self) -> &mut Option<FabricTlsOptions> {
        &mut self.tls
    }

    /// The `[tls]` section regardless of its fabric mode, so listeners can inherit its
    /// certificate material even when `mode = "off"` disables fabric TLS.
    pub fn raw_tls(&self) -> Option<&FabricTlsOptions> {
        self.tls.as_ref()
    }

    pub fn fabric_tls_mode(&self) -> TlsMode {
        self.tls.as_ref().map(|t| t.mode).unwrap_or_default()
    }

    pub fn tokio_listener_options(&self) -> &ListenerOptions<TokioConsolePort> {
        &self.tokio_console_listener_options
    }

    pub fn shutdown_grace_period(&self) -> Duration {
        self.shutdown_timeout.into()
    }
    // todo: It's imperative that the node doesn't change its name after start. Move this to a
    // Once lock to ensure it doesn't change over time, even if the physical hostname changes.
    pub fn node_name(&self) -> &str {
        self.node_name.as_ref().unwrap_or(&HOSTNAME)
    }

    /// The node location as defined in the configuration file, or the default configuration if
    /// unset.
    pub fn location(&self) -> &NodeLocation {
        static DEFAULT_LOCATION: NodeLocation = NodeLocation::new();
        self.location.as_ref().unwrap_or(&DEFAULT_LOCATION)
    }

    pub fn bind_address(&self) -> BindAddress<FabricPort> {
        self.fabric_listener_options.bind_address()
    }

    pub fn advertised_address(&self, address_book: &AddressBook) -> AdvertisedAddress<FabricPort> {
        self.fabric_listener_options()
            .advertised_address(address_book)
    }

    /// The control advertisement while control shares the fabric listener: the configured control
    /// address, else the configured control host with the fabric port and TLS mode, else the
    /// fabric advertised address.
    pub fn control_advertised_address(
        &self,
        address_book: &AddressBook,
    ) -> AdvertisedAddress<ControlPort> {
        if let Some(address) = &self.control.ctrl_advertised_address {
            address.clone()
        } else if let Some(host) = &self.control.ctrl_advertised_host {
            address_book
                .guess_advertised_address::<FabricPort>(Some(host))
                .coerce()
        } else {
            self.advertised_address(address_book).coerce()
        }
    }

    /// The fabric addresses this node publishes for callers in specific locations.
    pub fn advertised_addresses(&self) -> Vec<QualifiedAddress<FabricPort>> {
        self.advertised_addresses.iter().map(Into::into).collect()
    }

    /// The control addresses this node publishes for callers in specific locations. Without a
    /// configured control list, the fabric entries that the control port can serve are published
    /// for control too, because control RPCs share the fabric listener.
    pub fn control_advertised_addresses(&self) -> Vec<QualifiedAddress<ControlPort>> {
        if !self.control.ctrl_advertised_addresses.is_empty() {
            return self
                .control
                .ctrl_advertised_addresses
                .iter()
                .map(Into::into)
                .collect();
        }
        self.advertised_addresses
            .iter()
            .map(|entry| QualifiedAddress {
                address: entry.address.clone().coerce::<ControlPort>(),
                location: entry.location.clone(),
            })
            .filter(|entry| entry.address.clone().into_address().is_ok())
            .collect()
    }

    #[cfg(feature = "unsafe-mutable-config")]
    pub fn set_node_name(&mut self, node_name: impl Into<String>) {
        self.node_name = Some(node_name.into())
    }

    // same as node_name
    pub fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    #[cfg(feature = "unsafe-mutable-config")]
    pub fn set_cluster_name(&mut self, cluster_name: impl Into<String>) {
        self.cluster_name = cluster_name.into()
    }

    #[cfg(feature = "unsafe-mutable-config")]
    pub fn set_base_dir(&mut self, path: impl Into<PathBuf>) {
        self.base_dir = Some(path.into());
    }

    pub fn base_dir(&self) -> PathBuf {
        self.base_dir.clone().unwrap_or_else(|| {
            std::env::current_dir()
                .unwrap()
                .join(DEFAULT_STORAGE_DIRECTORY)
        })
    }

    #[cfg(feature = "test-util")]
    pub fn base_dir_opt(&self) -> Option<&PathBuf> {
        self.base_dir.as_ref()
    }

    #[cfg(target_os = "linux")]
    pub fn process_total_memory_size(&self) -> Option<NonZeroUsize> {
        self.process_total_memory_size.or_else(|| {
            [
                "/sys/fs/cgroup/memory.max", // cgroup v2, takes precedence
                "/sys/fs/cgroup/memory/memory.limit_in_bytes", // cgroup v1
            ]
            .iter()
            .find_map(|path| std::fs::read_to_string(path).ok())
            .and_then(|contents| contents.trim().parse().ok())
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn process_total_memory_size(&self) -> Option<NonZeroUsize> {
        self.process_total_memory_size
    }

    pub fn rocksdb_total_memory_size(&self) -> NonZeroByteCount {
        self.rocksdb_total_memory_size.max(MIN_ROCKSDB_MEMORY)
    }

    pub fn rocksdb_total_memtables_size(&self) -> NonZeroByteCount {
        let sanitized = self.rocksdb_total_memtables_ratio.clamp(0.1, 1.0) as f64;
        let total_mem = self.rocksdb_total_memory_size().as_usize() as f64;
        let memtables =
            ((total_mem * sanitized) as usize).max(MIN_MEMTABLE_TOTAL_BUDGET.as_usize());
        NonZeroByteCount::from(NonZeroUsize::new(memtables).unwrap())
    }

    pub fn storage_high_priority_bg_threads(&self) -> NonZeroUsize {
        self.storage_high_priority_bg_threads
            .unwrap_or_else(|| (*CPU_COUNT).try_into().unwrap())
    }

    pub fn default_thread_pool_size(&self) -> usize {
        self.default_thread_pool_size
            .unwrap_or_else(|| CPU_COUNT.get()) as usize
    }

    pub fn default_thread_stack_size(&self) -> Option<usize> {
        self.default_thread_stack_size.map(|s| s.as_usize())
    }

    pub fn storage_low_priority_bg_threads(&self) -> NonZeroUsize {
        self.storage_low_priority_bg_threads
            .unwrap_or_else(|| (*CPU_COUNT).try_into().unwrap())
    }

    pub fn storage_lifecycle_bg_threads(&self) -> NonZeroUsize {
        self.storage_lifecycle_bg_threads
            .unwrap_or(NonZeroUsize::new(8).unwrap())
    }

    pub fn rocksdb_high_priority_bg_threads(&self) -> NonZeroU32 {
        // Give 1/4 of the CPUs to flushes unless the user specifies a value.
        self.rocksdb_high_priority_threads
            .unwrap_or_else(|| CPU_COUNT.div_ceil(NonZeroU32::new(4).unwrap()))
    }

    pub fn rocksdb_low_priority_bg_threads(&self) -> NonZeroU32 {
        self.rocksdb_low_priority_threads.unwrap_or_else(|| {
            // how many cpu threads are assigned for high-priority background tasks?
            let remaining = CPU_COUNT
                .get()
                .saturating_sub(self.rocksdb_high_priority_bg_threads().get())
                .max(1);
            // Safe because of max(1) above.
            NonZeroU32::new(remaining).unwrap()
        })
    }

    /// set derived values if they are not configured to reduce verbose configurations
    pub fn set_derived_values(
        &mut self,
        network_options: &NetworkingOptions,
    ) -> Result<(), InvalidConfigurationError> {
        self.tokio_console_listener_options
            .merge(&self.fabric_listener_options);

        self.metadata_client.merge(network_options);

        Ok(())
    }

    pub fn hlc_max_drift(&self) -> Option<NonZeroUsize> {
        if self.hlc_max_drift.is_zero() {
            None
        } else {
            Some(
                NonZeroUsize::new(self.hlc_max_drift.as_millis() as usize)
                    .expect("duration milliseconds must fit into usize"),
            )
        }
    }

    pub fn schema_compression_level(&self) -> i32 {
        self.schema_compression_level.clamp(-22, 19)
    }
}

impl Default for CommonOptions {
    fn default() -> Self {
        Self {
            roles: EnumSet::all(),
            node_name: None,
            location: None,
            force_node_id: None,
            cluster_name: "localcluster".to_owned(),
            reject_misdirected_requests: false,
            // auto provision the cluster by default. This is very likely to change in the future to be
            // false by default. For now, this is true to make the converged deployment backward
            // compatible and easy for users.
            auto_provision: true,
            base_dir: None,
            metadata_client: MetadataClientOptions::default(),
            fabric_listener_options: Default::default(),
            control: Default::default(),
            advertised_addresses: Vec::new(),
            tls: None,
            default_num_partitions: 24,
            default_replication: ReplicationProperty::new_unchecked(1),
            disable_prometheus: false,
            #[allow(deprecated)]
            service_client: Default::default(),
            shutdown_timeout: NonZeroFriendlyDuration::from_secs_unchecked(60),
            tracing: TracingOptions::default(),
            log_filter: "warn,restate=info".to_string(),
            log_format: Default::default(),
            log_disable_ansi_codes: false,
            tokio_console_bind_address: None,
            tokio_console_listener_options: Default::default(),
            default_thread_pool_size: None,
            default_thread_stack_size: None,
            storage_high_priority_bg_threads: None,
            storage_low_priority_bg_threads: None,
            storage_lifecycle_bg_threads: None,
            process_total_memory_size: None,
            rocksdb_max_write_rate_per_second: NonZeroByteCount::try_from(7 * 1024 * 1024 * 1024)
                .unwrap(),
            rocksdb_write_rate_limiter_mode: RocksDbWriteRateLimiterMode::default(),
            rocksdb_total_memory_size: NonZeroByteCount::try_from(2 * 1024 * 1024 * 1024).unwrap(), // 2GiB
            rocksdb_total_memtables_ratio: 0.85, // (85% of rocksdb-total-memory-size)
            rocksdb_low_priority_threads: None,
            rocksdb_high_priority_threads: None,
            rocksdb_perf_level: PerfStatsLevel::EnableCount,
            rocksdb: Default::default(),
            metadata_update_interval: NonZeroFriendlyDuration::from_secs_unchecked(10),
            metadata_fetch_from_peer_timeout: NonZeroFriendlyDuration::from_secs_unchecked(3),
            network_error_retry_policy: RetryPolicy::exponential(
                Duration::from_millis(10),
                2.0,
                Some(15),
                Some(Duration::from_secs(5)),
            ),
            initialization_timeout: NonZeroFriendlyDuration::from_secs_unchecked(5 * 60),
            disable_telemetry: false,
            disable_config_sql_table: false,
            gossip: GossipOptions::default(),
            hlc_max_drift: FriendlyDuration::from_millis(5000),
            schema_compression_level: 1,
            experimental: Experimental::default(),
        }
    }
}

/// # Rocksdb write rate limiter mode
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum RocksDbWriteRateLimiterMode {
    /// # Auto-tuned
    ///
    /// Rocksdb adjusts the rate to the recent background IO demand, between 1/20 of
    /// `rocksdb-max-write-rate-per-second` and the full value. Under sustained demand the
    /// rate can increase by 5% roughly every 10 seconds, so after a quiet period a sudden
    /// write burst can start near the lower bound and take minutes to reach the full rate.
    #[default]
    AutoTuned,
    /// # Fixed
    ///
    /// Flushes and compactions share a fixed aggregate limit of
    /// `rocksdb-max-write-rate-per-second`, with no ramp-up. It does not guarantee throughput
    /// or reserve bandwidth for flushes. Use it when write bursts arrive faster than the
    /// auto-tuner ramps up, and set the limit to what the storage device can sustain.
    Fixed,
}

/// # Log format
#[cfg_attr(feature = "clap", derive(clap::ValueEnum))]
#[derive(Debug, Clone, Copy, Hash, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[serde(rename_all = "kebab-case")]
pub enum LogFormat {
    /// # Pretty
    ///
    /// Enables verbose logging. Not recommended in production.
    #[default]
    Pretty,
    /// # Compact
    ///
    /// Enables compact logging.
    Compact,
    /// # Json
    ///
    /// Enables json logging. You can use a json log collector to ingest these logs and further process them.
    Json,
}

/// # Metadata client options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, derive_builder::Builder, PartialEq)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(rename = "MetadataClientOptions", default)
)]
#[builder(default)]
#[serde(rename_all = "kebab-case", default)]
pub struct MetadataClientOptions {
    /// # Metadata client type
    ///
    /// Which metadata client type to use for the cluster.
    #[serde(flatten)]
    pub kind: MetadataClientKind,

    /// # Connect timeout
    ///
    /// TCP connection timeout for connecting to the metadata store.
    pub connect_timeout: NonZeroFriendlyDuration,

    /// # Metadata Store Keep Alive Interval
    ///
    /// Interval at which keep-alive probes are sent on the connection to the
    /// metadata store, to keep it alive and to detect a store that has become
    /// unreachable.
    pub keep_alive_interval: NonZeroFriendlyDuration,

    /// # Metadata Store Keep Alive Timeout
    ///
    /// How long to wait for a keep-alive probe to be acknowledged by the
    /// metadata store before treating the connection as dead and closing it.
    pub keep_alive_timeout: NonZeroFriendlyDuration,

    /// # Backoff policy used by the metadata client
    ///
    /// Backoff policy used by the metadata client when it encounters concurrent modifications.
    pub backoff_policy: RetryPolicy,

    /// # Metadata Network Message Size
    ///
    /// Maximum size of network messages that metadata client can receive from a metadata server.
    ///
    /// If unset, defaults to `networking.message-size-limit`. If set, it will be clamped at
    /// the value of `networking.message-size-limit` since larger messages cannot be transmitted
    /// over the cluster internal network.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_size_limit: Option<NonZeroByteCount>,
}

impl MetadataClientOptions {
    pub(crate) fn merge(&mut self, network_options: &NetworkingOptions) {
        self.message_size_limit = Some(
            self.message_size_limit
                .map(|limit| limit.min(network_options.message_size_limit))
                .unwrap_or(network_options.message_size_limit),
        );
    }

    pub fn message_size_limit(&self) -> NonZeroUsize {
        self.message_size_limit
            .map(|v| v.as_non_zero_usize())
            .unwrap_or(DEFAULT_MESSAGE_SIZE_LIMIT)
    }
}

impl Default for MetadataClientOptions {
    fn default() -> Self {
        Self {
            kind: MetadataClientKind::Replicated { addresses: vec![] },
            connect_timeout: NonZeroFriendlyDuration::from_secs_unchecked(3),
            keep_alive_interval: NonZeroFriendlyDuration::from_secs_unchecked(5),
            keep_alive_timeout: NonZeroFriendlyDuration::from_secs_unchecked(5),
            // default total time is ~5.3s
            backoff_policy: RetryPolicy::exponential(
                Duration::from_millis(100),
                1.4,
                Some(10),
                Some(Duration::from_millis(1000)),
            ),
            message_size_limit: None,
        }
    }
}

#[serde_as]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, derive_more::Display, PartialEq)]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "kebab-case",
    try_from = "MetadataClientKindShadow"
)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(
        title = "Metadata client type",
        description = "The metadata client type to store metadata",
        !try_from,
    )
)]
pub enum MetadataClientKind {
    /// Store metadata on the replicated metadata store that runs on nodes with the metadata-server role.
    #[display("replicated")]
    Replicated {
        /// # Restate metadata server address list
        #[cfg_attr(feature = "schemars", schemars(with = "Vec<String>"))]
        addresses: Vec<AdvertisedAddress<ControlPort>>,
    },
    /// Store metadata on an external etcd cluster.
    ///
    /// The addresses are formatted as `host:port`
    #[display("etcd")]
    Etcd {
        /// # Etcd cluster node address list
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        addresses: Vec<String>,
    },
    /// Store metadata on an external object store.
    #[display("object-store")]
    ObjectStore {
        /// # Object store path for metadata storage
        ///
        /// This location will be used to persist cluster metadata. Takes the form of a URL
        /// with `s3://` or `gs://` as the protocol and bucket name as the authority, plus
        /// an optional prefix specified as the path component.
        ///
        /// Examples: `s3://bucket/prefix`, `gs://bucket/prefix`
        ///
        /// For `gs://`, credentials come from the environment: a service account key named by
        /// `GOOGLE_SERVICE_ACCOUNT` or given inline in `GOOGLE_SERVICE_ACCOUNT_KEY`, else
        /// Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS` or the `gcloud`
        /// default file), else the instance metadata server. Workload identity federation
        /// (`external_account`) credential files are not supported. The `aws-*` options apply
        /// to `s3://` only.
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        path: String,

        #[serde(flatten)]
        object_store: ObjectStoreOptions,

        /// # Error retry policy
        ///
        /// Retry policy for the object store requests the metadata client
        /// makes, covering both reads of the current metadata version and the
        /// conditional writes used to update it.
        ///
        /// Retries here absorb the transient errors and throttling responses
        /// object stores return under load, so a short or non-retrying policy
        /// can surface those as metadata operation failures.
        #[serde(default = "MetadataClientKind::default_object_store_retry_policy")]
        object_store_retry_policy: RetryPolicy,
    },

    #[display("dynamo-db")]
    // Don't include the DynamoDB variant in our publicly released configuration schema because it
    // is a paid product only feature atm.
    #[cfg_attr(feature = "schemars", schemars(skip))]
    DynamoDb {
        /// # DynamoDB table name
        ///
        /// Name or ARN of the DynamoDB table that stores cluster metadata.
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        table: String,

        /// # Key Prefix
        ///
        /// Optional prefix added to each metadata key so multiple Restate clusters can share the same table.
        #[cfg_attr(feature = "schemars", schemars(with = "String"))]
        key_prefix: Option<String>,

        #[serde(flatten)]
        dynamo_db: DynamoDbOptions,
    },
}

impl MetadataClientKind {
    fn default_object_store_retry_policy() -> RetryPolicy {
        RetryPolicy::exponential(
            Duration::from_millis(100),
            2.,
            Some(10),
            Some(Duration::from_secs(10)),
        )
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(
    tag = "type",
    rename_all = "kebab-case",
    rename_all_fields = "kebab-case"
)]
// TODO(azmy): Remove this Shadow struct once we no longer support the `address` configuration param.
enum MetadataClientKindShadow {
    #[serde(alias = "embedded")]
    Replicated {
        address: Option<AdvertisedAddress<ControlPort>>,
        #[serde(default)]
        addresses: Vec<AdvertisedAddress<ControlPort>>,
    },
    Etcd {
        addresses: Vec<String>,
    },
    ObjectStore {
        path: String,
        #[serde(flatten)]
        object_store: ObjectStoreOptions,
        #[serde(default = "MetadataClientKind::default_object_store_retry_policy")]
        object_store_retry_policy: RetryPolicy,
    },
    DynamoDb {
        table: String,
        key_prefix: Option<String>,
        #[serde(flatten)]
        dynamo_db: DynamoDbOptions,
    },
    // Fallback to support not having to specify the type field
    #[serde(untagged)]
    Fallback {
        address: Option<AdvertisedAddress<ControlPort>>,
        #[serde(default)]
        addresses: Vec<AdvertisedAddress<ControlPort>>,
    },
}

impl TryFrom<MetadataClientKindShadow> for MetadataClientKind {
    type Error = &'static str;
    fn try_from(value: MetadataClientKindShadow) -> Result<Self, Self::Error> {
        let result = match value {
            MetadataClientKindShadow::ObjectStore {
                path,
                object_store,
                object_store_retry_policy,
            } => Self::ObjectStore {
                path,
                object_store,
                object_store_retry_policy,
            },
            MetadataClientKindShadow::Etcd { addresses } => Self::Etcd { addresses },
            MetadataClientKindShadow::DynamoDb {
                table,
                key_prefix,
                dynamo_db,
            } => Self::DynamoDb {
                table,
                key_prefix,
                dynamo_db,
            },
            MetadataClientKindShadow::Replicated { address, addresses }
            | MetadataClientKindShadow::Fallback { address, addresses } => Self::Replicated {
                addresses: match address {
                    Some(_) if !addresses.is_empty() => {
                        return Err(
                            "Conflicting configuration, embedded metadata-client cannot have both `address` and `addresses`",
                        );
                    }
                    Some(address) => vec![address],
                    None => addresses,
                },
            },
        };

        Ok(result)
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(title = "Tracing", description = "Options for tracing")
)]
#[derive(Default)]
pub struct TracingOptions {
    /// # Tracing Endpoint
    ///
    /// Default endpoint for user-invocation traces. Overridden by
    /// [`Self::tracing_services_endpoint`].
    ///
    /// Specify the tracing endpoint to send user-invocation traces to.
    /// Traces will be exported using [OTLP gRPC](https://opentelemetry.io/docs/specs/otlp/#otlpgrpc)
    /// through [opentelemetry_otlp](https://docs.rs/opentelemetry-otlp/0.12.0/opentelemetry_otlp/).
    ///
    /// To configure the sampling, please refer to the [opentelemetry autoconfigure docs](https://github.com/open-telemetry/opentelemetry-java/blob/main/sdk-extensions/autoconfigure/README.md#sampler).
    pub tracing_endpoint: Option<String>,

    /// # Services Tracing Endpoint
    ///
    /// Overrides [`Self::tracing_endpoint`] for services traces
    ///
    /// Specify the tracing endpoint to send services traces to.
    /// Traces will be exported using [OTLP gRPC](https://opentelemetry.io/docs/specs/otlp/#otlpgrpc)
    /// through [opentelemetry_otlp](https://docs.rs/opentelemetry-otlp/0.12.0/opentelemetry_otlp/).
    ///
    /// To configure the sampling, please refer to the [opentelemetry autoconfigure docs](https://github.com/open-telemetry/opentelemetry-java/blob/main/sdk-extensions/autoconfigure/README.md#sampler).
    pub tracing_services_endpoint: Option<String>,

    /// # Additional tracing headers
    ///
    /// Specify additional headers you want the system to send to the tracing endpoint (e.g.
    /// authentication headers).
    #[serde(skip_serializing_if = "SerdeableHeaderHashMap::is_empty")]
    #[serde(default)]
    pub tracing_headers: SerdeableHeaderHashMap,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(
    feature = "schemars",
    schemars(
        title = "Ingestion Options",
        description = "Options for ingestion client"
    )
)]
pub struct IngestionOptions {
    /// # Inflight Memory Budget
    ///
    /// Maximum total size of in-flight ingestion requests in bytes.
    /// Tune this to your workload so there are enough unpersisted
    /// requests for efficient batching without exhausting memory.
    ///
    /// Defaults to 1 MiB.
    pub inflight_memory_budget: NonZeroByteCount,

    /// # Connection retry policy
    ///
    /// Retry policy for the ingestion client. It must allow unlimited
    /// retries; if configured with a cap, the client falls back to
    /// retrying every 2 seconds.
    pub connection_retry_policy: RetryPolicy,

    /// # Request Batch Size
    ///
    /// Maximum size of a single ingestion request batch.
    /// Tune to keep enough requests per batch for
    /// throughput; overly large batches can increase tail latency.
    ///
    /// Defaults to 50 KiB.
    pub request_batch_size: NonZeroByteCount,
}

impl Default for IngestionOptions {
    fn default() -> Self {
        Self {
            inflight_memory_budget: NonZeroByteCount::new(
                NonZeroUsize::new(1024 * 1024).expect("non zero"),
            ), //1 MiB
            connection_retry_policy: RetryPolicy::exponential(
                Duration::from_millis(250),
                2.0,
                None,
                Some(Duration::from_secs(3)),
            ),
            request_batch_size: NonZeroByteCount::new(
                NonZeroUsize::new(50 * 1024).expect("non zero"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use googletest::prelude::eq;
    use googletest::{assert_that, elements_are, pat};
    use serde_json::json;

    use crate::config::{Configuration, ControlOptions, MetadataClientKind};
    use crate::config_loader::ConfigLoaderBuilder;
    use crate::net::address::{AdvertisedAddress, ControlPort, FabricPort};
    use crate::net::listener::AddressBook;

    use super::*;

    fn minimal_tls_config() -> FabricTlsOptions {
        toml::from_str(
            r#"
            cert-file = "/certs/node.crt"
            key-file = "/certs/node.key"
            ca-files = ["/certs/ca.crt"]
        "#,
        )
        .unwrap()
    }

    #[test]
    fn advertised_address_lists_parse_inherit_for_control_and_follow_tls_mode() {
        let with_lists = |fabric: serde_json::Value, control: serde_json::Value| {
            let mut json = serde_json::to_value(Configuration::default()).unwrap();
            json["advertised-addresses"] = fabric;
            json["ctrl-advertised-addresses"] = control;
            serde_json::from_value::<Configuration>(json)
        };
        let shown = |list: &[QualifiedAddress<ControlPort>]| {
            list.iter()
                .map(|entry| (entry.address.to_string(), entry.location.clone()))
                .collect::<Vec<_>>()
        };

        // An entry is `location@address`; the display form parses back to the same entry, and
        // a bare host defaults to `http` and the default port when dialed.
        let host_only: AdvertisedAddressEntry<FabricPort> = "us-east1@10.1.7.3".parse().unwrap();
        assert_eq!(
            host_only.address.into_address().unwrap().to_string(),
            "http://10.1.7.3:5122/"
        );
        // An address without a location is an entry for every caller.
        let everyone: AdvertisedAddressEntry<FabricPort> =
            "https://node-7.example.com".parse().unwrap();
        assert_eq!(everyone.location, None);
        assert_eq!(everyone.to_string(), "https://node-7.example.com/");
        assert_eq!(
            everyone
                .to_string()
                .parse::<AdvertisedAddressEntry<FabricPort>>()
                .unwrap(),
            everyone
        );
        let entry: AdvertisedAddressEntry<FabricPort> =
            " us-east1.az1@http://10.1.7.3:5122 ".parse().unwrap();
        assert_eq!(entry.to_string(), "us-east1.az1@http://10.1.7.3:5122/");
        assert_eq!(
            entry
                .to_string()
                .parse::<AdvertisedAddressEntry<FabricPort>>()
                .unwrap(),
            entry
        );
        for input in [
            "@http://10.1.7.3:5122",
            "us east1@http://10.1.7.3:5122",
            "us-east1@",
            "us-east1@not a url",
        ] {
            assert!(
                input.parse::<AdvertisedAddressEntry<FabricPort>>().is_err(),
                "{input}"
            );
        }
        // An `@` inside an address, after its `:`, does not start a location.
        for (input, location) in [
            ("unix:/run/user@host.sock", None),
            ("http://proxy:5122/rpc@node", None),
            ("us-east1@unix:/run/user@host.sock", Some("us-east1")),
        ] {
            let entry: AdvertisedAddressEntry<FabricPort> = input.parse().unwrap();
            assert_eq!(
                entry.location.as_ref().map(ToString::to_string).as_deref(),
                location,
                "{input}"
            );
            assert_eq!(entry.to_string(), input, "{input}");
        }

        // A list takes strings, or one comma-separated string as an environment variable does.
        let config = with_lists(
            json!([
                "us-east1.az1@http://10.1.7.3:5122",
                "us-east1@https://node-7.us-east1.internal"
            ]),
            json!("external@http://localhost:15122, us-east1@http://10.1.7.3:5122"),
        )
        .unwrap();
        assert_eq!(config.common.advertised_addresses.len(), 2);
        assert_eq!(config.common.control.ctrl_advertised_addresses.len(), 2);
        assert_eq!(
            config.common.control.ctrl_advertised_addresses[0].to_string(),
            "external@http://localhost:15122/"
        );
        // An empty value is an empty list, but an empty entry is an error.
        let config = with_lists(json!(""), json!("  ")).unwrap();
        assert!(config.common.advertised_addresses.is_empty());
        assert!(config.common.control.ctrl_advertised_addresses.is_empty());
        for (fabric, control) in [
            (json!(["@http://h:5122"]), json!([])),
            (
                json!([{ "address": "http://h:5122", "location": "x" }]),
                json!([]),
            ),
            (json!([]), json!("us-east1@http://h:5122,not a url")),
            (json!([""]), json!([])),
            (
                json!([]),
                json!("us-east1@http://h:5122,,external@http://h:15122"),
            ),
        ] {
            assert!(
                with_lists(fabric.clone(), control.clone()).is_err(),
                "{fabric} {control}"
            );
        }

        // Without lists nothing is published and the dump stays as it was.
        let mut config = Configuration::default();
        config.common.set_node_name("address-lists");
        assert!(config.advertised_addresses().is_empty());
        assert!(config.control_advertised_addresses().is_empty());
        assert!(!config.dump().unwrap().contains("advertised-addresses"));

        config.common.advertised_addresses = vec![
            "us-east1.az1@http://10.1.7.3:5122".parse().unwrap(),
            "us-east1@https://node-7.us-east1.internal".parse().unwrap(),
        ];
        config.validate().unwrap();
        let fabric = config.advertised_addresses();
        assert_eq!(fabric.len(), 2);
        assert_eq!(
            fabric[0]
                .location
                .as_ref()
                .map(ToString::to_string)
                .as_deref(),
            Some("us-east1.az1")
        );
        // Control inherits the fabric list, retyped for the control port.
        let expected: Vec<_> = fabric
            .iter()
            .map(|entry| (entry.address.to_string(), entry.location.clone()))
            .collect();
        assert_eq!(shown(&config.control_advertised_addresses()), expected);

        // A configured control list replaces the inherited one.
        config.common.control.ctrl_advertised_addresses =
            vec!["external@http://localhost:15122".parse().unwrap()];
        config.validate().unwrap();
        let control = config.control_advertised_addresses();
        assert_eq!(control.len(), 1);
        assert_eq!(control[0].address.to_string(), "http://localhost:15122/");

        // Both lists round-trip through the TOML dump as strings.
        let dump = config.dump().unwrap();
        assert!(
            dump.contains("\"us-east1.az1@http://10.1.7.3:5122/\""),
            "{dump}"
        );
        let round_trip: Configuration = toml::from_str(&dump).unwrap();
        assert_eq!(
            round_trip.common.advertised_addresses,
            config.common.advertised_addresses
        );
        assert_eq!(
            round_trip.common.control.ctrl_advertised_addresses,
            config.common.control.ctrl_advertised_addresses
        );

        // With TLS required, plaintext entries fail like the scalar does at startup.
        let mut tls = minimal_tls_config();
        tls.mode = TlsMode::Require;
        config.common.tls = Some(tls);
        let err = config.validate().unwrap_err();
        assert!(
            matches!(
                err,
                InvalidConfigurationError::AdvertisedAddress {
                    key: "advertised-addresses",
                    ..
                }
            ),
            "{err}"
        );
        config.common.advertised_addresses.remove(0);
        let err = config.validate().unwrap_err();
        assert!(
            matches!(
                err,
                InvalidConfigurationError::AdvertisedAddress {
                    key: "ctrl-advertised-addresses",
                    ..
                }
            ),
            "{err}"
        );
        config.common.control.ctrl_advertised_addresses.clear();
        config.validate().unwrap();

        // With TLS preferred, plaintext entries pass validation; the warnings are logged at node
        // startup next to the scalar's.
        config.common.advertised_addresses =
            vec!["us-east1.az1@http://10.1.7.3:5122".parse().unwrap()];
        config.common.tls.as_mut().unwrap().mode = TlsMode::Prefer;
        config.validate().unwrap();
    }

    #[tokio::test]
    async fn control_advertisement_uses_shared_listener_and_explicit_overrides() {
        let dir = restate_test_util::tempdir().unwrap();
        let mut config = Configuration::default();
        config.common.roles.clear();
        config.common.fabric_listener_options = ListenerOptions {
            listen_mode: Some(ListenMode::Tcp),
            bind_address: Some("127.0.0.1:0".parse().unwrap()),
            advertised_host: Some("fabric.example.com".parse().unwrap()),
            ..Default::default()
        };
        let mut tls = minimal_tls_config();
        tls.mode = TlsMode::Prefer;
        config.common.tls = Some(tls);

        let mut address_book = AddressBook::new(dir.path().to_owned());
        address_book.bind_from_config(&config).await.unwrap();
        let port = address_book
            .get_bound_addresses::<FabricPort>()
            .unwrap()
            .tcp_bind_address()
            .unwrap()
            .port();
        assert_ne!(port, 0);
        let fabric = config.common.advertised_address(&address_book);
        assert_eq!(
            config.control_advertised_address(&address_book),
            fabric.clone().coerce()
        );
        assert!(!config.dump().unwrap().contains("[control]"));
        assert!(!config.dump().unwrap().contains("ctrl-"));

        for host in ["control.example.com", "[2001:db8::7]"] {
            config.common.control.ctrl_advertised_host = Some(host.parse().unwrap());
            assert_eq!(
                config.control_advertised_address(&address_book),
                format!("https://{host}:{port}").parse().unwrap()
            );
            assert_eq!(config.common.advertised_address(&address_book), fabric);
        }

        let proxy = "https://control.example.com:8443/rpc".parse().unwrap();
        config.common.control.ctrl_advertised_address = Some(proxy);
        assert_eq!(
            config.control_advertised_address(&address_book),
            config
                .common
                .control
                .ctrl_advertised_address
                .clone()
                .unwrap()
        );
        let dump = config.dump().unwrap();
        assert!(!dump.contains("[control]"));
        let dumped: toml::Value = toml::from_str(&dump).unwrap();
        assert!(dumped.get("control").is_none());
        assert!(dumped.get("ctrl-advertised-host").is_some());
        assert!(dumped.get("ctrl-advertised-address").is_some());
        let round_trip: Configuration = toml::from_str(&dump).unwrap();
        assert_eq!(
            round_trip.control_advertised_address(&address_book),
            config.control_advertised_address(&address_book)
        );

        #[cfg(feature = "schemars")]
        {
            let schema = schemars::schema_for!(CommonOptions);
            let properties = schema.get("properties").unwrap();
            assert!(properties.get("control").is_none());
            for name in ["ctrl-advertised-host", "ctrl-advertised-address"] {
                assert!(properties.get(name).is_some(), "missing schema for {name}");
            }
        }

        config.common.control = ControlOptions::default();
        for address in [
            "http://fabric.example.com:8122/prefix",
            "https://fabric.example.com:8443/prefix",
            "unix:/run/restate/fabric.sock",
        ] {
            config.common.fabric_listener_options.advertised_address =
                Some(address.parse().unwrap());
            assert_eq!(
                config.control_advertised_address(&address_book),
                address.parse().unwrap()
            );
        }

        // With Unix-only listening, infer the actual fabric socket, not control.sock.
        config.common.tls = None;
        config.common.fabric_listener_options = ListenerOptions {
            listen_mode: Some(ListenMode::Unix),
            ..Default::default()
        };
        let mut unix_book = AddressBook::new(dir.path().to_owned());
        unix_book.bind_from_config(&config).await.unwrap();
        assert_eq!(
            config.control_advertised_address(&unix_book),
            AdvertisedAddress::new_uds(dir.path().join("fabric.sock").canonicalize().unwrap())
        );
    }

    #[test]
    fn advertised_hosts_are_validated_at_load() {
        let dir = restate_test_util::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let load = |toml: &str| {
            std::fs::write(&path, toml).unwrap();
            ConfigLoaderBuilder::default()
                .path(Some(path.clone()))
                .build()
                .unwrap()
                .load_once()
        };

        // These used to panic during provisioning or join, or advertise a wrong address. Errors
        // in flattened configuration sections carry no key path, so the message quotes the value.
        for (section, key, value) in [
            ("", "advertised-host", "bad host"),
            ("[admin]", "advertised-host", "user@host"),
            ("", "ctrl-advertised-host", "host:8443"),
        ] {
            let err = load(&format!("{section}\n{key} = \"{value}\"")).unwrap_err();
            let message = err.to_string();
            assert!(
                message.contains(&format!("'{value}' is not a host name")),
                "{message}"
            );
        }
        let config = load("node-name = \"n1\"\nadvertised-host = \"[2001:db8::7]\"").unwrap();
        let host = config
            .common
            .fabric_listener_options
            .advertised_host
            .unwrap();
        assert_eq!(host.as_str(), "[2001:db8::7]");
    }

    #[test]
    fn tls_config_defaults() {
        assert!(CommonOptions::default().tls.is_none());

        let opts = minimal_tls_config();
        assert_eq!(opts.mode, TlsMode::Off);
        assert_eq!(opts.cert_file, PathBuf::from("/certs/node.crt"));
        assert_eq!(opts.key_file, PathBuf::from("/certs/node.key"));
        assert_eq!(opts.ca_files, vec![PathBuf::from("/certs/ca.crt")]);
        assert!(!opts.require_client_auth);
        assert_eq!(*opts.refresh_interval, Duration::from_secs(60));
        assert!(opts.allowed_subject_names.is_empty());

        let common = CommonOptions {
            tls: Some(opts),
            ..CommonOptions::default()
        };
        let serialized = toml::to_string(&common).unwrap();
        assert!(serialized.contains("[tls]"));
        assert!(!serialized.contains("[networking.tls]"));
        let deserialized: CommonOptions = toml::from_str(&serialized).unwrap();
        assert!(deserialized.tls.is_some());
    }

    #[test]
    fn rocksdb_write_rate_limiter_mode() {
        let defaults = CommonOptions::default();
        assert_eq!(
            defaults.rocksdb_write_rate_limiter_mode,
            RocksDbWriteRateLimiterMode::AutoTuned
        );
        let serialized = toml::to_string(&defaults).unwrap();
        assert!(serialized.contains(r#"rocksdb-write-rate-limiter-mode = "auto-tuned""#));

        let fixed: CommonOptions =
            toml::from_str(&serialized.replace(r#""auto-tuned""#, r#""fixed""#)).unwrap();
        assert_eq!(
            fixed.rocksdb_write_rate_limiter_mode,
            RocksDbWriteRateLimiterMode::Fixed
        );
    }

    #[test]
    fn gcp_federation_feature_uses_the_advertised_name() {
        let mut experimental = Experimental::default();
        assert!(!experimental.is_gcp_workload_identity_federation_enabled());

        experimental.set_gcp_workload_identity_federation(true);
        assert_eq!(
            experimental
                .features()
                .get("gcp_workload_identity_federation"),
            Some(&true)
        );
    }

    #[test]
    fn tls_mode_rollout_semantics() {
        for (mode, enabled, advertises, plaintext) in [
            (TlsMode::Off, false, false, true),
            (TlsMode::Allow, true, false, true),
            (TlsMode::Prefer, true, true, true),
            (TlsMode::Require, true, true, false),
        ] {
            assert_eq!(mode.is_enabled(), enabled, "{mode:?}");
            assert_eq!(mode.advertises_tls(), advertises, "{mode:?}");
            assert_eq!(mode.accepts_plaintext(), plaintext, "{mode:?}");
        }
    }

    fn minimal_server_tls() -> ServerTlsOptions {
        ServerTlsOptions {
            mode: TlsMode::Require,
            cert_file: Some("/certs/node.crt".into()),
            key_file: Some("/certs/node.key".into()),
            ca_files: vec!["/certs/ca.crt".into()],
            ..ServerTlsOptions::default()
        }
    }

    fn config_with_random_tcp_ports() -> serde_json::Value {
        let mut json = serde_json::to_value(Configuration::default()).unwrap();
        for (prefix, random_ports) in [("", true), ("ingress", true), ("admin", true)] {
            let section = if prefix.is_empty() {
                &mut json
            } else {
                &mut json[prefix]
            };
            section["listen-mode"] = json!("tcp");
            section["use-random-ports"] = json!(random_ports);
        }
        json
    }

    #[tokio::test]
    async fn fabric_tls_only_config_keeps_ingress_and_admin_plaintext() {
        let mut json = config_with_random_tcp_ports();
        json["tls"] = json!({
            "mode": "require",
            "cert-file": "/certs/node.crt",
            "key-file": "/certs/node.key",
            "ca-files": ["/certs/ca.crt"],
            "require-client-auth": true,
            "allowed-subject-names": ["spiffe://domain/*"],
        });
        let config: Configuration = serde_json::from_value(json).unwrap();

        // Existing `[tls]`-only deployments must not start terminating TLS on ingress or admin.
        assert_eq!(config.ingress.tls.mode, TlsMode::Off);
        assert_eq!(config.admin.tls.mode, TlsMode::Off);
        config.validate().unwrap();

        let dir = restate_test_util::tempdir().unwrap();
        let mut book = AddressBook::new(dir.path().to_owned());
        book.bind_from_config(&config).await.unwrap();
        assert!(
            config
                .common
                .advertised_address(&book)
                .to_string()
                .starts_with("https://"),
            "fabric should advertise https"
        );
        for address in [
            config.ingress.advertised_address(&book).to_string(),
            config.admin.advertised_address(&book).to_string(),
        ] {
            assert!(address.starts_with("http://"), "{address}");
        }
    }

    #[tokio::test]
    async fn advertised_address_follows_each_listener_tls_mode() {
        let mut json = config_with_random_tcp_ports();
        json["ingress"]["tls"] = json!({ "mode": "prefer" });
        json["admin"]["tls"] = json!({ "mode": "allow" });
        let config: Configuration = serde_json::from_value(json).unwrap();

        let dir = restate_test_util::tempdir().unwrap();
        let mut book = AddressBook::new(dir.path().to_owned());
        book.bind_from_config(&config).await.unwrap();
        assert!(
            config
                .ingress
                .advertised_address(&book)
                .to_string()
                .starts_with("https://")
        );
        assert!(
            config
                .admin
                .advertised_address(&book)
                .to_string()
                .starts_with("http://")
        );
        // The fabric remains unaffected by listener-specific TLS modes.
        assert!(
            config
                .common
                .advertised_address(&book)
                .to_string()
                .starts_with("http://")
        );
    }

    #[test]
    fn server_tls_resolution_rejects_unsafe_client_auth_combinations() {
        let mut tls = minimal_server_tls();
        assert!(tls.resolve("ingress.tls", None).unwrap().is_some());

        tls.allowed_subject_names = vec!["*".to_owned()];
        tls.require_client_auth = false;
        let err = tls.resolve("ingress.tls", None).unwrap_err();
        assert!(
            err.to_string().contains("require-client-auth is false"),
            "{err}"
        );

        tls.require_client_auth = true;
        tls.allowed_subject_names.clear();
        let err = tls.resolve("ingress.tls", None).unwrap_err();
        assert!(
            err.to_string().contains("allowed-subject-names is empty"),
            "{err}"
        );

        tls.allowed_subject_names = vec!["*".to_owned()];
        tls.ca_files.clear();
        let err = tls.resolve("ingress.tls", None).unwrap_err();
        assert!(err.to_string().contains("ca-files is empty"), "{err}");

        // Even when `[tls]` provides `ca-files`, ingress/admin must not inherit the fabric CA.
        let shared = minimal_tls_config();
        let err = tls.resolve("ingress.tls", Some(&shared)).unwrap_err();
        assert!(
            err.to_string().contains("not inherited from [tls]"),
            "{err}"
        );

        // Without client auth, CA files are not needed and are dropped from the resolved spec.
        tls.require_client_auth = false;
        tls.allowed_subject_names.clear();
        let resolved = tls.resolve("ingress.tls", None).unwrap().unwrap();
        assert!(resolved.ca_files.is_empty());
    }

    #[test]
    fn configuration_tls_validation_covers_ingress_and_admin() {
        let mut json = config_with_random_tcp_ports();
        json["ingress"]["tls"] = json!({ "mode": "require" });
        let config: Configuration = serde_json::from_value(json.clone()).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("cert-file is not set"), "{err}");

        json["ingress"]["tls"] = json!({
            "mode": "require",
            "cert-file": "/certs/node.crt",
            "key-file": "/certs/node.key",
        });
        json["ingress"]["advertised-address"] = json!("http://ingress.example.com:8080");
        let config: Configuration = serde_json::from_value(json.clone()).unwrap();
        let err = config.validate().unwrap_err();
        assert!(
            matches!(
                err,
                InvalidConfigurationError::AdvertisedAddress {
                    key: "ingress.advertised-address",
                    ..
                }
            ),
            "{err}"
        );

        json["ingress"]["tls"] = json!({
            "mode": "require",
            "cert-file": "/certs/node.crt",
            "key-file": "/certs/node.key",
        });
        // Clear the earlier explicit http:// address so this case fails only because of Unix mode.
        json["ingress"]
            .as_object_mut()
            .unwrap()
            .remove("advertised-address");
        json["ingress"]["listen-mode"] = json!("unix");
        let config: Configuration = serde_json::from_value(json.clone()).unwrap();
        let err = config.validate().unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("unix sockets") && message.contains("TLS"),
            "{err}"
        );

        json["ingress"] = config_with_random_tcp_ports()["ingress"].clone();
        json["admin"]["tls"] = json!({
            "mode": "require",
            "cert-file": "/certs/node.crt",
            "key-file": "/certs/node.key",
        });
        json["admin"]["advertised-admin-endpoint"] = json!("unix:/run/restate/admin.sock");
        let config: Configuration = serde_json::from_value(json.clone()).unwrap();
        let err = config.validate().unwrap_err();
        assert!(
            matches!(
                err,
                InvalidConfigurationError::AdvertisedAddress {
                    key: "admin.advertised-admin-endpoint",
                    ..
                }
            ),
            "{err}"
        );

        // `[tls]` with mode `off` is a shared certificate source for listeners that enable TLS.
        let mut json = config_with_random_tcp_ports();
        json["tls"] = json!({
            "mode": "off",
            "cert-file": "/certs/shared.crt",
            "key-file": "/certs/shared.key",
        });
        json["ingress"]["tls"] = json!({ "mode": "require" });
        let config: Configuration = serde_json::from_value(json).unwrap();
        config.validate().unwrap();
        let resolved = config
            .ingress
            .tls
            .resolve("ingress.tls", config.common.raw_tls())
            .unwrap()
            .unwrap();
        assert_eq!(resolved.cert_file, PathBuf::from("/certs/shared.crt"));
        assert_eq!(resolved.key_file, PathBuf::from("/certs/shared.key"));
        assert_eq!(resolved.min_version, TlsVersion::V1_2);

        // `min-version` inherits from `[tls]` when unset on a listener, and can be overridden.
        let mut json = config_with_random_tcp_ports();
        json["tls"] = json!({
            "mode": "off",
            "min-version": "1.3",
            "cert-file": "/certs/shared.crt",
            "key-file": "/certs/shared.key",
        });
        json["ingress"]["tls"] = json!({ "mode": "require", "min-version": "1.2" });
        json["admin"]["tls"] = json!({ "mode": "require" });
        let config: Configuration = serde_json::from_value(json).unwrap();
        config.validate().unwrap();
        assert_eq!(
            config
                .ingress
                .tls
                .resolve("ingress.tls", config.common.raw_tls())
                .unwrap()
                .unwrap()
                .min_version,
            TlsVersion::V1_2
        );
        assert_eq!(
            config
                .admin
                .tls
                .resolve("admin.tls", config.common.raw_tls())
                .unwrap()
                .unwrap()
                .min_version,
            TlsVersion::V1_3
        );

        // Outbound HTTP TLS rejects `tls-use-system-roots = false` with empty `tls-ca-files`.
        let mut json = config_with_random_tcp_ports();
        json["worker"]["invoker"]["tls-use-system-roots"] = json!(false);
        let config: Configuration = serde_json::from_value(json.clone()).unwrap();
        assert!(config.validate().is_err());

        json["worker"]["invoker"]["tls-ca-files"] =
            json!("/certs/custom-ca.pem,/certs/extra-ca.pem");
        json["worker"]["invoker"]["tls-min-version"] = json!("1.3");
        let config: Configuration = serde_json::from_value(json).unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.worker.invoker.service_client.http.tls_ca_files,
            vec![
                PathBuf::from("/certs/custom-ca.pem"),
                PathBuf::from("/certs/extra-ca.pem"),
            ]
        );
        assert_eq!(
            config.worker.invoker.service_client.http.tls_min_version,
            TlsVersion::V1_3
        );
    }

    #[test]
    fn env_tls_lists_round_trip_without_rewriting_inherited_fields() {
        let dir = restate_test_util::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        let vars = [
            ("RESTATE_TLS__MODE", "allow"),
            ("RESTATE_TLS__CERT_FILE", "/certs/node.crt"),
            ("RESTATE_TLS__KEY_FILE", "/certs/node.key"),
            ("RESTATE_TLS__CA_FILES", "/etc/restate/tls/ca.crt"),
            ("RESTATE_TLS__REQUIRE_CLIENT_AUTH", "true"),
            ("RESTATE_TLS__ALLOWED_SUBJECT_NAMES", "*"),
            ("RESTATE_INGRESS__TLS__MODE", "allow"),
            ("RESTATE_ADMIN__TLS__MODE", "allow"),
        ];
        for (key, value) in vars {
            // SAFETY: this test owns these unique variables for its duration.
            unsafe { std::env::set_var(key, value) };
        }

        let load = |path: Option<PathBuf>, load_env: bool| {
            ConfigLoaderBuilder::default()
                .path(path)
                .load_env(load_env)
                .build()
                .unwrap()
                .load_once()
                .unwrap()
        };
        let config = load(None, true);
        for (key, _) in vars {
            unsafe { std::env::remove_var(key) };
        }

        let shared = config.common.raw_tls().unwrap();
        assert_eq!(shared.mode, TlsMode::Allow);
        assert_eq!(
            shared.ca_files,
            vec![PathBuf::from("/etc/restate/tls/ca.crt")]
        );
        assert_eq!(shared.allowed_subject_names, vec!["*".to_owned()]);
        assert!(shared.require_client_auth);

        let ingress = config
            .ingress
            .tls
            .resolve("ingress.tls", config.common.raw_tls())
            .unwrap()
            .unwrap();
        let admin = config
            .admin
            .tls
            .resolve("admin.tls", config.common.raw_tls())
            .unwrap()
            .unwrap();
        for resolved in [&ingress, &admin] {
            assert_eq!(resolved.cert_file, shared.cert_file);
            assert_eq!(resolved.key_file, shared.key_file);
            assert!(!resolved.require_client_auth);
            assert!(resolved.allowed_subject_names.is_empty());
            assert!(resolved.ca_files.is_empty());
        }

        let dump = config.dump().unwrap();
        let dumped: toml::Value = toml::from_str(&dump).unwrap();
        assert!(
            dumped["ingress"]["tls"].get("cert-file").is_none(),
            "inherited cert-file must not be written into ingress.tls"
        );
        std::fs::write(&config_path, dump).unwrap();
        let reloaded = load(Some(config_path), false);
        for (resolved, reloaded) in [
            (
                &ingress,
                reloaded
                    .ingress
                    .tls
                    .resolve("ingress.tls", reloaded.common.raw_tls())
                    .unwrap()
                    .unwrap(),
            ),
            (
                &admin,
                reloaded
                    .admin
                    .tls
                    .resolve("admin.tls", reloaded.common.raw_tls())
                    .unwrap()
                    .unwrap(),
            ),
        ] {
            assert_eq!(resolved.cert_file, reloaded.cert_file);
            assert_eq!(resolved.key_file, reloaded.key_file);
            assert_eq!(resolved.ca_files, reloaded.ca_files);
            assert_eq!(resolved.require_client_auth, reloaded.require_client_auth);
            assert_eq!(
                resolved.allowed_subject_names,
                reloaded.allowed_subject_names
            );
        }
    }

    #[test]
    fn tls_config_validation() {
        let mut opts = minimal_tls_config();
        assert!(opts.validate().is_ok());

        // `mode = "off"` only ignores fabric client-auth settings; enable TLS before checking them.
        opts.mode = TlsMode::Allow;
        opts.require_client_auth = true;
        let err = opts.validate().unwrap_err();
        assert!(
            err.to_string().contains("allowed-subject-names is empty"),
            "unexpected validation error: {err}"
        );

        opts.allowed_subject_names = vec!["*".to_owned()];
        assert!(opts.validate().is_ok());

        opts.allowed_subject_names = vec!["spiffe://domain/restate-*".to_owned()];
        assert!(opts.validate().is_ok());

        opts.require_client_auth = false;
        opts.allowed_subject_names.clear();
        assert!(opts.validate().is_ok());
    }

    #[test]
    #[ignore]
    fn metadata_client_kind_backwards_compatibility() -> googletest::Result<()> {
        let address_only = r#"
        address = "http://127.0.0.1:15123/"
        "#;

        let metadata_client_kind: MetadataClientKind = toml::from_str(address_only)?;

        assert_that!(
            metadata_client_kind,
            pat!(MetadataClientKind::Replicated {
                addresses: elements_are![eq(AdvertisedAddress::from_str(
                    "http://127.0.0.1:15123/"
                )
                .unwrap())]
            })
        );

        let addresses_only = r#"
        addresses = ["http://127.0.0.1:15123/", "http://127.0.0.1:15124/"]
        "#;

        let metadata_client_kind: MetadataClientKind = toml::from_str(addresses_only)?;

        assert_that!(
            metadata_client_kind,
            pat!(MetadataClientKind::Replicated {
                addresses: elements_are![
                    eq(AdvertisedAddress::from_str("http://127.0.0.1:15123/").unwrap()),
                    eq(AdvertisedAddress::from_str("http://127.0.0.1:15124/").unwrap())
                ]
            })
        );

        let addresses_only = r#"
        type = "etcd"
        addresses = ["http://127.0.0.1:15123/", "http://127.0.0.1:15124/"]
        "#;

        let metadata_client_kind: MetadataClientKind = toml::from_str(addresses_only)?;

        assert_that!(
            metadata_client_kind,
            pat!(MetadataClientKind::Etcd {
                addresses: elements_are![
                    eq("http://127.0.0.1:15123/"),
                    eq("http://127.0.0.1:15124/")
                ]
            })
        );

        Ok(())
    }

    #[test]
    #[ignore]
    fn metadata_client_compatibility() -> googletest::Result<()> {
        let temp_dir = restate_test_util::tempdir()?;
        let config_path_address = temp_dir.path().join("config1.toml");
        let config_file_address = r#"
        [metadata-client]
        address = "http://127.0.0.1:15123/"
        "#;

        std::fs::write(config_path_address.clone(), config_file_address)?;

        let config_loader = ConfigLoaderBuilder::default()
            .path(Some(config_path_address))
            .build()?;
        let configuration = config_loader.load_once()?;

        assert_that!(
            configuration.common.metadata_client.kind,
            pat!(MetadataClientKind::Replicated {
                addresses: elements_are![eq(AdvertisedAddress::from_str(
                    "http://127.0.0.1:15123/"
                )
                .unwrap())]
            })
        );

        let config_path_addresses = temp_dir.path().join("config2.toml");
        let config_file_addresses = r#"
        [metadata-client]
        addresses = ["http://127.0.0.1:15123/", "http://127.0.0.1:15124/"]
        "#;

        std::fs::write(config_path_addresses.clone(), config_file_addresses)?;

        let config_loader = ConfigLoaderBuilder::default()
            .path(Some(config_path_addresses))
            .build()?;
        let configuration = config_loader.load_once()?;

        assert_that!(
            configuration.common.metadata_client.kind,
            pat!(MetadataClientKind::Replicated {
                addresses: elements_are![
                    eq(AdvertisedAddress::from_str("http://127.0.0.1:15123/").unwrap()),
                    eq(AdvertisedAddress::from_str("http://127.0.0.1:15124/").unwrap())
                ]
            })
        );

        let config_path_etcd = temp_dir.path().join("config2.toml");
        let config_file_etcd = r#"
        [metadata-client]
        type = "etcd"
        addresses = ["http://127.0.0.1:15123/", "http://127.0.0.1:15124/"]
        "#;

        std::fs::write(config_path_etcd.clone(), config_file_etcd)?;

        let config_loader = ConfigLoaderBuilder::default()
            .path(Some(config_path_etcd))
            .build()?;
        let configuration = config_loader.load_once()?;

        assert_that!(
            configuration.common.metadata_client.kind,
            pat!(MetadataClientKind::Etcd {
                addresses: elements_are![
                    eq("http://127.0.0.1:15123/"),
                    eq("http://127.0.0.1:15124/")
                ]
            })
        );

        Ok(())
    }
}
