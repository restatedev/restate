// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use metrics::{counter, gauge};
use rustls::{ClientConfig, ServerConfig};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{info, warn};

use restate_clock::WallClock;
use restate_types::config::{FabricTlsOptions, ResolvedServerTlsOptions, TlsVersion};

use crate::metric_definitions::{
    TLS_CERT_EXPIRY_SECONDS, TLS_CERT_LAST_RELOAD_SECONDS, TLS_CERT_RELOAD_ERRORS_TOTAL,
};
use crate::{ShutdownError, TaskCenter, TaskId, TaskKind, cancellation_watcher};

mod acceptor;
mod materials;
mod policy;
mod verifier;

#[cfg(test)]
mod tests;

pub use acceptor::{
    AcceptedTcpStream, TLS_NEGOTIATION_TIMEOUT, TcpTlsAcceptor, TlsEnforcement,
    accept_tcp_transport,
};
pub use materials::load_certs_from_file;
pub use policy::{
    PROTOCOL_VERSIONS, crypto_provider, install_default_crypto_provider, protocol_versions,
};

use materials::{RawIdentity, RawTlsMaterials, build_client_config, build_server_config};

/// Process-wide fabric TLS client configuration, set once at node startup when
/// `[tls]` is enabled so metadata-store, raft, and control channels all pick up
/// the current client identity and server verifier.
static GLOBAL_CLIENT_CONFIG: OnceLock<TlsClientConfig> = OnceLock::new();

/// Paths to a client certificate/key pair on disk.
#[derive(Clone, Copy)]
pub struct ClientIdentityFiles<'a> {
    pub cert_file: &'a Path,
    pub key_file: &'a Path,
}

/// Holds a hot-swappable rustls [`ClientConfig`] for outbound fabric connections.
#[derive(Clone)]
pub struct TlsClientConfig {
    config: Arc<ArcSwap<ClientConfig>>,
}

impl TlsClientConfig {
    /// Builds a client configuration from disk. A `None` identity yields a
    /// server-auth-only configuration (valid when `require-client-auth = false`).
    pub fn new<S: AsRef<str>>(
        identity: Option<ClientIdentityFiles<'_>>,
        ca_files: &[impl AsRef<Path>],
        allowed_subject_names: &[S],
    ) -> anyhow::Result<Self> {
        Self::new_with_min_version(
            identity,
            ca_files,
            allowed_subject_names,
            TlsVersion::default(),
        )
    }

    pub fn new_with_min_version<S: AsRef<str>>(
        identity: Option<ClientIdentityFiles<'_>>,
        ca_files: &[impl AsRef<Path>],
        allowed_subject_names: &[S],
        min_version: TlsVersion,
    ) -> anyhow::Result<Self> {
        let identity = identity
            .map(|id| RawIdentity::read_blocking(id.cert_file, id.key_file))
            .transpose()?;
        let ca_paths: Vec<&Path> = ca_files.iter().map(|p| p.as_ref()).collect();
        let materials = RawTlsMaterials::read_blocking(identity, &ca_paths)?;
        let allowed: Vec<String> = allowed_subject_names
            .iter()
            .map(|n| n.as_ref().to_owned())
            .collect();
        let client = build_client_config(&materials, &allowed, &[b"h2".to_vec()], min_version)?;
        Ok(Self {
            config: Arc::new(ArcSwap::from_pointee(client)),
        })
    }

    pub fn from_fabric_options(opts: &FabricTlsOptions) -> anyhow::Result<Self> {
        Self::new_with_min_version(
            Some(ClientIdentityFiles {
                cert_file: &opts.cert_file,
                key_file: &opts.key_file,
            }),
            &opts.ca_files,
            &opts.allowed_subject_names,
            opts.min_version,
        )
    }

    pub(crate) fn tls_connector(&self) -> TlsConnector {
        TlsConnector::from(self.config.load_full())
    }

    /// Registers this handle as the process-wide fabric TLS client config.
    /// Returns `false` if one was already registered.
    pub fn set_global(&self) -> bool {
        GLOBAL_CLIENT_CONFIG.set(self.clone()).is_ok()
    }

    pub fn global() -> Option<&'static TlsClientConfig> {
        GLOBAL_CLIENT_CONFIG.get()
    }
}

/// Complete specification for loading, serving, and hot-reloading TLS materials
/// on one inbound listener.
#[derive(Clone)]
pub struct ServerTlsSpec {
    /// Listener name used in metrics (`listener` label) and logs.
    pub listener: &'static str,
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_files: Vec<PathBuf>,
    pub require_client_auth: bool,
    pub allowed_subject_names: Vec<String>,
    pub refresh_interval: Duration,
    pub alpn_protocols: Vec<Vec<u8>>,
    pub min_version: TlsVersion,
}

impl ServerTlsSpec {
    pub fn from_fabric_options(opts: &FabricTlsOptions) -> Self {
        Self {
            listener: "fabric",
            cert_file: opts.cert_file.clone(),
            key_file: opts.key_file.clone(),
            ca_files: opts.ca_files.clone(),
            require_client_auth: opts.require_client_auth,
            allowed_subject_names: opts.allowed_subject_names.clone(),
            refresh_interval: *opts.refresh_interval,
            alpn_protocols: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            min_version: opts.min_version,
        }
    }

    pub fn from_resolved(
        listener: &'static str,
        opts: ResolvedServerTlsOptions,
        alpn_protocols: Vec<Vec<u8>>,
    ) -> Self {
        Self {
            listener,
            cert_file: opts.cert_file,
            key_file: opts.key_file,
            ca_files: opts.ca_files,
            require_client_auth: opts.require_client_auth,
            allowed_subject_names: opts.allowed_subject_names,
            refresh_interval: *opts.refresh_interval,
            alpn_protocols,
            min_version: opts.min_version,
        }
    }
}

/// Holds a hot-swappable rustls [`ServerConfig`] for one inbound listener.
#[derive(Clone)]
pub struct TlsServerConfig {
    config: Arc<ArcSwap<ServerConfig>>,
    listener: &'static str,
}

impl TlsServerConfig {
    /// Loads a server-only listener's TLS materials and returns the serving
    /// handle paired with its [`TlsReloader`].
    pub fn from_spec(spec: ServerTlsSpec) -> anyhow::Result<(Self, TlsReloader)> {
        let materials = RawTlsMaterials::read_blocking_for(&spec, false)?;
        let server_cfg = Arc::new(build_server_config(&materials, &spec)?);
        let not_after = materials.leaf_not_after()?;
        let digest = materials.digest();
        let listener = spec.listener;

        let shared = Arc::new(ArcSwap::new(server_cfg));
        record_loaded(listener, not_after);

        let handle = Self {
            config: Arc::clone(&shared),
            listener,
        };
        let reloader = TlsReloader {
            spec,
            server: shared,
            client: None,
            digest,
            not_after,
        };
        Ok((handle, reloader))
    }

    /// Loads fabric server and client TLS configurations from a single disk
    /// read and returns both handles paired with a single [`TlsReloader`] that
    /// rebuilds both from the same snapshot on every rotation.
    pub fn new_fabric_pair(
        opts: &FabricTlsOptions,
    ) -> anyhow::Result<(Self, TlsClientConfig, TlsReloader)> {
        let spec = ServerTlsSpec::from_fabric_options(opts);
        let materials = RawTlsMaterials::read_blocking_for(&spec, true)?;
        let server_cfg = Arc::new(build_server_config(&materials, &spec)?);
        let client_cfg = Arc::new(build_client_config(
            &materials,
            &spec.allowed_subject_names,
            &[b"h2".to_vec()],
            spec.min_version,
        )?);
        let not_after = materials.leaf_not_after()?;
        let digest = materials.digest();
        let listener = spec.listener;

        let shared_server = Arc::new(ArcSwap::new(server_cfg));
        let shared_client = Arc::new(ArcSwap::new(client_cfg));
        record_loaded(listener, not_after);

        let server = Self {
            config: Arc::clone(&shared_server),
            listener,
        };
        let client = TlsClientConfig {
            config: Arc::clone(&shared_client),
        };
        let reloader = TlsReloader {
            spec,
            server: shared_server,
            client: Some(shared_client),
            digest,
            not_after,
        };
        Ok((server, client, reloader))
    }

    pub fn listener(&self) -> &'static str {
        self.listener
    }

    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.config.load_full()
    }

    pub fn tls_acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.server_config())
    }
}

/// Periodically polls certificate files on disk and swaps updated rustls
/// configurations into the paired [`TlsServerConfig`] (and fabric
/// [`TlsClientConfig`]). Owns no private key bytes between ticks.
pub struct TlsReloader {
    spec: ServerTlsSpec,
    server: Arc<ArcSwap<ServerConfig>>,
    client: Option<Arc<ArcSwap<ClientConfig>>>,
    digest: [u8; 32],
    not_after: i64,
}

impl TlsReloader {
    /// Spawns the background reload task on the current [`TaskCenter`].
    pub fn spawn(mut self) -> Result<TaskId, ShutdownError> {
        let task_name = format!("{}-tls-cert-reloader", self.spec.listener);
        let interval = self.spec.refresh_interval;
        TaskCenter::spawn(TaskKind::Background, task_name, async move {
            let mut cancelled = std::pin::pin!(cancellation_watcher());
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // skip immediate tick; startup already loaded certs
            loop {
                tokio::select! {
                    _ = &mut cancelled => return Ok(()),
                    _ = ticker.tick() => {}
                }
                // Race in-flight file I/O against shutdown so reload never delays exit.
                tokio::select! {
                    _ = &mut cancelled => return Ok(()),
                    _ = self.reload_once() => {}
                }
            }
        })
    }

    /// Attempts one certificate reload. Returns `Ok(true)` when a new config was
    /// installed, `Ok(false)` when the on-disk digest was unchanged. Failures
    /// increment the error metric and keep serving the previous configuration.
    async fn reload_once(&mut self) -> anyhow::Result<bool> {
        let with_client = self.client.is_some();
        let (materials, digest) =
            match RawTlsMaterials::read_consistent_snapshot(&self.spec, with_client).await {
                Ok(snapshot) => snapshot,
                Err(e) => return self.fail(e),
            };
        if digest == self.digest {
            self.touch_last_reload();
            return Ok(false);
        }

        match self.rebuild_and_store(&materials, digest) {
            Ok(()) => Ok(true),
            Err(first_error) => {
                // Retry once: an in-place non-symlink update replaces cert/key/CA
                // files separately, so a read landing between writes can observe
                // a mismatched pair.
                let (materials, digest) = match RawTlsMaterials::read_consistent_snapshot(
                    &self.spec,
                    with_client,
                )
                .await
                {
                    Ok(snapshot) => snapshot,
                    Err(e) => return self.fail(e),
                };
                if digest == self.digest {
                    self.touch_last_reload();
                    return Ok(false);
                }
                match self.rebuild_and_store(&materials, digest) {
                    Ok(()) => Ok(true),
                    Err(retry) => {
                        self.record_error();
                        warn!(
                            listener = self.spec.listener,
                            "Failed to reload TLS certificates (retried once): {first_error}; retry: {retry}"
                        );
                        Err(retry)
                    }
                }
            }
        }
    }

    fn rebuild_and_store(
        &mut self,
        materials: &RawTlsMaterials,
        digest: [u8; 32],
    ) -> anyhow::Result<()> {
        let server_cfg = Arc::new(build_server_config(materials, &self.spec)?);
        let client_cfg = match &self.client {
            Some(_) => Some(Arc::new(build_client_config(
                materials,
                &self.spec.allowed_subject_names,
                &[b"h2".to_vec()],
                self.spec.min_version,
            )?)),
            None => None,
        };
        let not_after = materials.leaf_not_after()?;

        // Nothing is stored until every configuration built cleanly.
        self.server.store(server_cfg);
        if let (Some(slot), Some(cfg)) = (&self.client, client_cfg) {
            slot.store(cfg);
        }

        let previous_not_after = self.not_after;
        self.digest = digest;
        self.not_after = not_after;
        record_loaded(self.spec.listener, not_after);
        info!(
            listener = self.spec.listener,
            previous_not_after, not_after, "Reloaded TLS certificate"
        );
        Ok(())
    }

    fn touch_last_reload(&self) {
        gauge!(TLS_CERT_LAST_RELOAD_SECONDS, "listener" => self.spec.listener)
            .set(WallClock::now_us() as f64 / 1_000_000.0);
    }

    fn record_error(&self) {
        counter!(TLS_CERT_RELOAD_ERRORS_TOTAL, "listener" => self.spec.listener).increment(1);
    }

    fn fail<T>(&self, error: anyhow::Error) -> anyhow::Result<T> {
        self.record_error();
        warn!(
            listener = self.spec.listener,
            "Failed to reload TLS certificates, keeping the current configuration: {error}"
        );
        Err(error)
    }

    #[cfg(test)]
    fn not_after(&self) -> i64 {
        self.not_after
    }
}

fn record_loaded(listener: &'static str, not_after: i64) {
    gauge!(TLS_CERT_EXPIRY_SECONDS, "listener" => listener).set(not_after as f64);
    gauge!(TLS_CERT_LAST_RELOAD_SECONDS, "listener" => listener)
        .set(WallClock::now_us() as f64 / 1_000_000.0);
    if not_after < now_unix_secs() {
        warn!(
            listener,
            not_after, "Serving an expired TLS certificate; renew the certificate files"
        );
    }
}

fn now_unix_secs() -> i64 {
    (WallClock::now_us() / 1_000_000) as i64
}
