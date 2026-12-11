// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use metrics::{counter, gauge};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
use rustls::crypto::aws_lc_rs::{cipher_suite, kx_group};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{
    ClientConfig, DistinguishedName, RootCertStore, ServerConfig, SignatureScheme,
    SupportedCipherSuite,
};
use sha2::{Digest, Sha256};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{info, warn};
use wildmatch::WildMatchPattern;
use x509_parser::prelude::*;

use restate_clock::WallClock;
use restate_types::config::FabricTlsOptions;

use crate::metric_definitions::{
    TLS_CERT_EXPIRY_SECONDS, TLS_CERT_LAST_RELOAD_SECONDS, TLS_CERT_RELOAD_ERRORS_TOTAL,
};
use crate::{ShutdownError, TaskCenter, TaskId, TaskKind, cancellation_watcher};

/// Protocol versions offered by Restate's TLS crypto policy.
pub const PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];

/// Key exchange groups offered by Restate's TLS crypto policy, post-quantum first.
const KX_GROUPS: &[&dyn SupportedKxGroup] = &[
    kx_group::X25519MLKEM768,
    kx_group::SECP256R1MLKEM768,
    kx_group::MLKEM1024,
    kx_group::X25519,
    kx_group::SECP384R1,
    kx_group::SECP256R1,
];

/// Forward-secret AEAD cipher suites offered by Restate's TLS crypto policy.
const CIPHER_SUITES: &[SupportedCipherSuite] = &[
    cipher_suite::TLS13_AES_256_GCM_SHA384,
    cipher_suite::TLS13_AES_128_GCM_SHA256,
    cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
    cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
    cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
];

/// The authoritative TLS crypto policy for Restate: [`PROTOCOL_VERSIONS`] combined
/// with the post-quantum first key exchange groups and forward-secret AEAD cipher
/// suites below. All TLS configurations must be built from this provider.
pub fn crypto_provider() -> CryptoProvider {
    CryptoProvider {
        kx_groups: KX_GROUPS.to_vec(),
        cipher_suites: CIPHER_SUITES.to_vec(),
        ..rustls::crypto::aws_lc_rs::default_provider()
    }
}

/// Installs [`crypto_provider()`] as the process-wide rustls default provider if no
/// provider is installed yet, then verifies that the installed provider matches this
/// module's policy. Calling it repeatedly is a no-op beyond that check.
pub fn install_default_crypto_provider() {
    if CryptoProvider::get_default().is_none() {
        crypto_provider()
            .install_default()
            .expect("no other default crypto provider being installed");
    }

    let installed = CryptoProvider::get_default().expect("a default crypto provider is installed");
    assert_eq!(
        installed
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>(),
        KX_GROUPS
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>(),
        "installed rustls crypto provider does not match Restate's TLS key exchange policy"
    );
    assert_eq!(
        installed
            .cipher_suites
            .iter()
            .map(|suite| suite.suite())
            .collect::<Vec<_>>(),
        CIPHER_SUITES
            .iter()
            .map(|suite| suite.suite())
            .collect::<Vec<_>>(),
        "installed rustls crypto provider does not match Restate's TLS cipher suite policy"
    );
}

/// The process-wide fabric TLS client configuration, set once at node startup when
/// `[tls]` is configured. Fabric TLS configuration is process-global
/// (like [`restate_types::config::Configuration`]), and channels to fabric
/// peers are created from many places that dial advertised addresses directly
/// (metadata-store client, raft networking, control channels) — they all pick
/// up the client identity and server verifier through this handle.
static GLOBAL_CLIENT_CONFIG: OnceLock<TlsClientConfig> = OnceLock::new();

/// Paths to a client certificate/key pair on disk.
#[derive(Clone, Copy)]
pub struct ClientIdentityFiles<'a> {
    pub cert_file: &'a Path,
    pub key_file: &'a Path,
}

/// One generation of rustls configurations. Fabric listeners keep the server and
/// client configurations in a single bundle behind one `ArcSwap`, so a reload
/// installs both in one atomic store and they can never disagree about the
/// loaded certificate generation.
struct TlsBundle {
    server: Option<Arc<ServerConfig>>,
    client: Option<Arc<ClientConfig>>,
}

/// Holds hot-swappable TLS material for outbound fabric connections.
#[derive(Clone)]
pub struct TlsClientConfig {
    bundle: Arc<ArcSwap<TlsBundle>>,
}

impl TlsClientConfig {
    /// A `None` identity yields a server-auth-only configuration (sufficient
    /// for clusters with `require-client-auth = false`).
    pub fn new<S: AsRef<str>>(
        identity: Option<ClientIdentityFiles<'_>>,
        ca_files: &[impl AsRef<Path>],
        allowed_subject_names: &[S],
    ) -> anyhow::Result<Self> {
        let (identity, ca_files) = match identity {
            Some(identity) => (
                Some(RawIdentity::read_blocking(
                    identity.cert_file,
                    identity.key_file,
                )?),
                ca_files.iter().map(|p| p.as_ref()).collect::<Vec<_>>(),
            ),
            None => (
                None,
                ca_files.iter().map(|p| p.as_ref()).collect::<Vec<_>>(),
            ),
        };
        let materials = RawTlsMaterials::read_blocking(identity, &ca_files)?;
        let allowed: Vec<String> = allowed_subject_names
            .iter()
            .map(|n| n.as_ref().to_owned())
            .collect();
        let client = build_client_config(&materials, &allowed, &[b"h2".to_vec()])?;
        Ok(Self {
            bundle: Arc::new(ArcSwap::from_pointee(TlsBundle {
                server: None,
                client: Some(Arc::new(client)),
            })),
        })
    }

    pub fn from_fabric_options(opts: &FabricTlsOptions) -> anyhow::Result<Self> {
        Self::new(
            Some(ClientIdentityFiles {
                cert_file: &opts.cert_file,
                key_file: &opts.key_file,
            }),
            &opts.ca_files,
            &opts.allowed_subject_names,
        )
    }

    fn client_config(&self) -> Arc<ClientConfig> {
        self.bundle
            .load()
            .client
            .clone()
            .expect("client TLS configuration is present in the bundle")
    }

    /// Returns a connector using the latest client TLS configuration.
    pub(crate) fn tls_connector(&self) -> TlsConnector {
        TlsConnector::from(self.client_config())
    }

    /// Registers this configuration as the process-wide fabric TLS client configuration.
    /// Returns false if one was already set.
    pub fn set_global(&self) -> bool {
        GLOBAL_CLIENT_CONFIG.set(self.clone()).is_ok()
    }

    /// The process-wide fabric TLS client configuration, if fabric TLS is configured.
    pub fn global() -> Option<&'static TlsClientConfig> {
        GLOBAL_CLIENT_CONFIG.get()
    }
}

/// Everything needed to load, serve and hot-reload the TLS materials of one
/// listener (fabric today; ingress/admin in later chunks).
#[derive(Clone)]
pub struct ServerTlsSpec {
    /// Name used as the `listener` metric label and in logs.
    pub listener: &'static str,
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_files: Vec<PathBuf>,
    pub require_client_auth: bool,
    pub allowed_subject_names: Vec<String>,
    pub refresh_interval: Duration,
    pub alpn_protocols: Vec<Vec<u8>>,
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
        }
    }
}

/// Shared, reloader-owned state for one [`TlsServerConfig`].
struct TlsConfigState {
    not_after: AtomicI64,
    /// Digest of the materials currently served. Comparing digests avoids
    /// rebuilding configurations when the files have not changed.
    digest: Mutex<[u8; 32]>,
}

/// Holds a hot-swappable TLS configuration for inbound connections.
#[derive(Clone)]
pub struct TlsServerConfig {
    bundle: Arc<ArcSwap<TlsBundle>>,
    state: Arc<TlsConfigState>,
    listener: &'static str,
}

impl TlsServerConfig {
    pub fn new(opts: &FabricTlsOptions) -> anyhow::Result<Self> {
        Self::from_spec(&ServerTlsSpec::from_fabric_options(opts))
    }

    pub fn from_spec(spec: &ServerTlsSpec) -> anyhow::Result<Self> {
        let materials = RawTlsMaterials::read_blocking_for(spec, false)?;
        Self::from_materials(spec, materials, false).map(|(server, _)| server)
    }

    /// Loads the fabric server and client configurations from a single read of
    /// the certificate files and returns handles sharing one bundle, so every
    /// reload swaps both configurations in one atomic store.
    pub fn new_fabric_pair(opts: &FabricTlsOptions) -> anyhow::Result<(Self, TlsClientConfig)> {
        let spec = ServerTlsSpec::from_fabric_options(opts);
        let materials = RawTlsMaterials::read_blocking_for(&spec, true)?;
        let (server, client) = Self::from_materials(&spec, materials, true)?;
        let client = client.expect("fabric bundles always carry a client configuration");
        Ok((server, client))
    }

    fn from_materials(
        spec: &ServerTlsSpec,
        materials: RawTlsMaterials,
        with_client: bool,
    ) -> anyhow::Result<(Self, Option<TlsClientConfig>)> {
        let bundle = build_bundle(&materials, spec, with_client)?;
        let not_after = materials.leaf_not_after()?;
        let digest = materials.digest();
        let shared = Arc::new(ArcSwap::from_pointee(bundle));

        let config = Self {
            bundle: Arc::clone(&shared),
            state: Arc::new(TlsConfigState {
                not_after: AtomicI64::new(not_after),
                digest: Mutex::new(digest),
            }),
            listener: spec.listener,
        };
        config.record_loaded(not_after);
        let client = with_client.then(|| TlsClientConfig { bundle: shared });
        Ok((config, client))
    }

    /// Unix timestamp (seconds) at which the served leaf certificate expires.
    pub fn not_after(&self) -> i64 {
        self.state.not_after.load(Ordering::Relaxed)
    }

    /// Digest of the currently served TLS materials.
    fn current_digest(&self) -> [u8; 32] {
        *self.state.digest.lock().expect("digest mutex poisoned")
    }

    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.bundle
            .load()
            .server
            .clone()
            .expect("server TLS configuration is present in the bundle")
    }

    pub fn tls_acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.server_config())
    }

    fn record_loaded(&self, not_after: i64) {
        gauge!(TLS_CERT_EXPIRY_SECONDS, "listener" => self.listener).set(not_after as f64);
        gauge!(TLS_CERT_LAST_RELOAD_SECONDS, "listener" => self.listener)
            .set(WallClock::now_us() as f64 / 1_000_000.0);
        if not_after < now_unix_secs() {
            warn!(
                listener = self.listener,
                not_after, "Serving an expired TLS certificate; renew the certificate files"
            );
        }
    }
}

fn now_unix_secs() -> i64 {
    (WallClock::now_us() / 1_000_000) as i64
}

/// PEM contents read from disk in one snapshot. Dropped as soon as the rustls
/// configurations are built; the private key is never retained in memory.
struct RawIdentity {
    cert_file: PathBuf,
    key_file: PathBuf,
    cert_bytes: Vec<u8>,
    key_bytes: Vec<u8>,
}

impl RawIdentity {
    fn read_blocking(cert_file: &Path, key_file: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            cert_file: cert_file.to_owned(),
            key_file: key_file.to_owned(),
            cert_bytes: read_file_blocking(cert_file)?,
            key_bytes: read_file_blocking(key_file)?,
        })
    }

    async fn read(cert_file: &Path, key_file: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            cert_file: cert_file.to_owned(),
            key_file: key_file.to_owned(),
            cert_bytes: read_file(cert_file).await?,
            key_bytes: read_file(key_file).await?,
        })
    }
}

struct RawTlsMaterials {
    identity: Option<RawIdentity>,
    ca_files: Vec<PathBuf>,
    ca_bytes: Vec<Vec<u8>>,
}

impl RawTlsMaterials {
    fn read_blocking(identity: Option<RawIdentity>, ca_files: &[&Path]) -> anyhow::Result<Self> {
        let mut ca = Vec::with_capacity(ca_files.len());
        for path in ca_files {
            ca.push((path.to_path_buf(), read_file_blocking(path)?));
        }
        Ok(Self::assemble(identity, ca))
    }

    /// Reads a listener's materials. CA files are only read when they are
    /// actually used: a server that does not require client auth (and does not
    /// need a fabric client configuration) must not be blocked by an unused CA
    /// path at startup or during rotation.
    fn read_blocking_for(spec: &ServerTlsSpec, with_client: bool) -> anyhow::Result<Self> {
        let identity = Some(RawIdentity::read_blocking(&spec.cert_file, &spec.key_file)?);
        let ca_files: Vec<&Path> = if include_cas(spec, with_client) {
            spec.ca_files.iter().map(PathBuf::as_path).collect()
        } else {
            Vec::new()
        };
        Self::read_blocking(identity, &ca_files)
    }

    async fn read(spec: &ServerTlsSpec, with_client: bool) -> anyhow::Result<Self> {
        let identity = Some(RawIdentity::read(&spec.cert_file, &spec.key_file).await?);
        let ca_paths: &[PathBuf] = if include_cas(spec, with_client) {
            &spec.ca_files
        } else {
            &[]
        };
        let mut ca = Vec::with_capacity(ca_paths.len());
        for path in ca_paths {
            ca.push((path.clone(), read_file(path).await?));
        }
        Ok(Self::assemble(identity, ca))
    }

    fn assemble(identity: Option<RawIdentity>, ca: Vec<(PathBuf, Vec<u8>)>) -> Self {
        let (ca_files, ca_bytes) = ca.into_iter().unzip();
        Self {
            identity,
            ca_files,
            ca_bytes,
        }
    }

    /// Length-framed SHA-256 over every material that influences the built
    /// configurations, so concatenation ambiguity cannot mask a change.
    fn digest(&self) -> [u8; 32] {
        fn frame(hasher: &mut Sha256, bytes: &[u8]) {
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        }

        let mut hasher = Sha256::new();
        match &self.identity {
            Some(identity) => {
                hasher.update([1u8]);
                frame(&mut hasher, &identity.cert_bytes);
                frame(&mut hasher, &identity.key_bytes);
            }
            None => {
                hasher.update([0u8]);
            }
        }
        hasher.update((self.ca_bytes.len() as u64).to_le_bytes());
        for bytes in &self.ca_bytes {
            frame(&mut hasher, bytes);
        }
        hasher.finalize().into()
    }

    /// Expiry timestamp of the leaf certificate in the snapshot.
    fn leaf_not_after(&self) -> anyhow::Result<i64> {
        let identity = self
            .identity
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("TLS materials have no certificate"))?;
        let certs = parse_certs(&identity.cert_file, &identity.cert_bytes)?;
        let leaf = certs
            .first()
            .expect("parse_certs rejects empty certificate files");
        let (_, cert) = X509Certificate::from_der(leaf.as_ref()).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse the leaf certificate in '{}': {e}",
                identity.cert_file.display()
            )
        })?;
        Ok(cert.tbs_certificate.validity().not_after.timestamp())
    }
}

fn read_file_blocking(path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| anyhow::anyhow!("Failed to read '{}': {e}", path.display()))
}

async fn read_file(path: &Path) -> anyhow::Result<Vec<u8>> {
    tokio::fs::read(path)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to read '{}': {e}", path.display()))
}

/// CA files are needed for mTLS verification and for fabric client
/// configurations; a plain server-only listener ignores them.
fn include_cas(spec: &ServerTlsSpec, with_client: bool) -> bool {
    spec.require_client_auth || with_client
}

/// Builds one generation of configurations from a single materials snapshot.
fn build_bundle(
    materials: &RawTlsMaterials,
    spec: &ServerTlsSpec,
    with_client: bool,
) -> anyhow::Result<TlsBundle> {
    let server = Arc::new(build_server_config(materials, spec)?);
    let client = if with_client {
        Some(Arc::new(build_client_config(
            materials,
            &spec.allowed_subject_names,
            &[b"h2".to_vec()],
        )?))
    } else {
        None
    };
    Ok(TlsBundle {
        server: Some(server),
        client,
    })
}

/// Builds the rustls server configuration for `spec` from one materials snapshot.
fn build_server_config(
    materials: &RawTlsMaterials,
    spec: &ServerTlsSpec,
) -> anyhow::Result<ServerConfig> {
    let identity = materials
        .identity
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("TLS materials have no certificate identity"))?;
    let certs = parse_certs(&identity.cert_file, &identity.cert_bytes)?;
    let key = parse_private_key(&identity.key_file, &identity.key_bytes)?;

    let provider = Arc::new(crypto_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(PROTOCOL_VERSIONS)?;

    let builder = if spec.require_client_auth {
        let mut root_store = RootCertStore::empty();
        for (path, bytes) in materials.ca_files.iter().zip(&materials.ca_bytes) {
            for cert in parse_certs(path, bytes)? {
                root_store.add(cert)?;
            }
        }
        let webpki_verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider).build()?;

        // Any list containing "*" matches every subject, so the verifier would
        // be pure overhead. An empty list is rejected by validate() when client
        // auth is on; tolerated here for direct construction in tests.
        let ca_only_trust = spec.allowed_subject_names.is_empty()
            || spec.allowed_subject_names.iter().any(|s| s == "*");
        if ca_only_trust {
            builder.with_client_cert_verifier(webpki_verifier)
        } else {
            let san_verifier = SubjectNameVerifier {
                inner: webpki_verifier,
                allowed_patterns: spec.allowed_subject_names.clone(),
            };
            builder.with_client_cert_verifier(Arc::new(san_verifier))
        }
    } else {
        builder.with_no_client_auth()
    };

    let mut config = builder.with_single_cert(certs, key).map_err(|e| {
        anyhow::anyhow!(
            "TLS certificate '{}' and private key '{}' are not a valid pair: {e}",
            identity.cert_file.display(),
            identity.key_file.display()
        )
    })?;
    config.alpn_protocols.clone_from(&spec.alpn_protocols);
    Ok(config)
}

/// Shared reload logic for server-only and fabric (server + client) listeners.
/// The reloader itself keeps no key material; every tick re-reads the files.
struct TlsReloader {
    spec: ServerTlsSpec,
    server: TlsServerConfig,
    /// Whether the shared bundle also carries a client configuration (fabric).
    with_client: bool,
}

impl TlsReloader {
    /// Performs one reload attempt. Returns `true` if new configurations were
    /// built and installed, `false` if the on-disk materials were unchanged.
    /// Errors are recorded in the reload-error metric and keep serving the
    /// current configuration.
    async fn reload_once(&self) -> anyhow::Result<bool> {
        let (materials, digest) = match self.read_consistent_snapshot().await {
            Ok(snapshot) => snapshot,
            Err(e) => return self.fail(e),
        };
        if digest == self.current_digest() {
            self.touch_last_reload();
            return Ok(false);
        }

        match self.rebuild_and_store(&materials, digest) {
            Ok(()) => Ok(true),
            Err(first_error) => {
                // Retry once with a fresh consistent snapshot: an in-place
                // non-symlink update replaces cert/key/CA files separately, so
                // a read landing between writes can see a mismatched pair.
                let (materials, digest) = match self.read_consistent_snapshot().await {
                    Ok(snapshot) => snapshot,
                    Err(e) => return self.fail(e),
                };
                if digest == self.current_digest() {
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

    /// Reads cert, key and (when applicable) every CA file from a single
    /// filesystem generation by verifying that the canonical target of every
    /// file is unchanged before and after the reads. A Kubernetes `..data`
    /// symlink swap landing mid-read changes at least one canonical path and
    /// triggers a retry, even when the leaf cert itself was unchanged across
    /// a multi-file CA rotation.
    async fn read_consistent_snapshot(&self) -> anyhow::Result<(RawTlsMaterials, [u8; 32])> {
        const MAX_ATTEMPTS: usize = 3;
        for attempt in 0..MAX_ATTEMPTS {
            let before = self.canonical_targets().await?;
            let materials = RawTlsMaterials::read(&self.spec, self.with_client).await?;
            let after = self.canonical_targets().await?;
            if before == after {
                let digest = materials.digest();
                return Ok((materials, digest));
            }
            if attempt + 1 == MAX_ATTEMPTS {
                anyhow::bail!(
                    "TLS files changed concurrently during reload after {MAX_ATTEMPTS} attempts"
                );
            }
        }
        unreachable!()
    }

    async fn canonical_targets(&self) -> anyhow::Result<Vec<PathBuf>> {
        let mut paths = vec![&self.spec.cert_file, &self.spec.key_file];
        if include_cas(&self.spec, self.with_client) {
            paths.extend(self.spec.ca_files.iter());
        }
        let mut targets = Vec::with_capacity(paths.len());
        for path in paths {
            let target = tokio::fs::canonicalize(path)
                .await
                .map_err(|e| anyhow::anyhow!("Failed to resolve '{}': {e}", path.display()))?;
            targets.push(target);
        }
        Ok(targets)
    }

    fn current_digest(&self) -> [u8; 32] {
        self.server.current_digest()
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

    /// Builds server and (for fabric) client configurations from the SAME
    /// materials snapshot, then installs them with a single atomic store.
    /// Nothing is stored unless every configuration built successfully.
    fn rebuild_and_store(
        &self,
        materials: &RawTlsMaterials,
        digest: [u8; 32],
    ) -> anyhow::Result<()> {
        let bundle = build_bundle(materials, &self.spec, self.with_client)?;
        let not_after = materials.leaf_not_after()?;

        let previous_not_after = self.server.not_after();
        self.server.bundle.store(Arc::new(bundle));
        *self
            .server
            .state
            .digest
            .lock()
            .expect("digest mutex poisoned") = digest;
        self.server
            .state
            .not_after
            .store(not_after, Ordering::Relaxed);

        self.server.record_loaded(not_after);
        info!(
            listener = self.spec.listener,
            previous_not_after, not_after, "Reloaded TLS certificate"
        );
        Ok(())
    }
}

fn spawn_reload_task(
    task_name: String,
    reloader: TlsReloader,
    interval: Duration,
) -> Result<TaskId, ShutdownError> {
    TaskCenter::spawn(TaskKind::Background, task_name, async move {
        let mut cancelled = std::pin::pin!(cancellation_watcher());
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // skip first immediate tick
        loop {
            tokio::select! {
                _ = &mut cancelled => return Ok(()),
                _ = ticker.tick() => {}
            }
            // Errors are logged and counted inside `reload_once`. Racing it
            // against shutdown means an in-flight read never delays exit.
            tokio::select! {
                _ = &mut cancelled => return Ok(()),
                _ = reloader.reload_once() => {}
            }
        }
    })
}

/// Spawns the certificate hot-reloader for a server-only listener.
pub fn spawn_server_reloader(
    spec: ServerTlsSpec,
    server_config: &TlsServerConfig,
) -> Result<TaskId, ShutdownError> {
    let task_name = format!("{}-tls-cert-reloader", spec.listener);
    let reloader = TlsReloader {
        spec,
        server: server_config.clone(),
        with_client: false,
    };
    let interval = reloader.spec.refresh_interval;
    spawn_reload_task(task_name, reloader, interval)
}

/// Spawns the certificate hot-reloader for fabric TLS. Server and client
/// configurations share one bundle, so a reload installs both atomically.
pub fn spawn_fabric_reloader(
    opts: FabricTlsOptions,
    server_config: &TlsServerConfig,
    client_config: &TlsClientConfig,
) -> Result<TaskId, ShutdownError> {
    debug_assert!(
        Arc::ptr_eq(&server_config.bundle, &client_config.bundle),
        "fabric server and client configurations must share one bundle"
    );
    let spec = ServerTlsSpec::from_fabric_options(&opts);
    let task_name = format!("{}-tls-cert-reloader", spec.listener);
    let reloader = TlsReloader {
        spec,
        server: server_config.clone(),
        with_client: true,
    };
    let interval = reloader.spec.refresh_interval;
    spawn_reload_task(task_name, reloader, interval)
}

/// Returns true if the certificate's Subject Common Name (CN) or any Subject
/// Alternative Name (DNS/URI) matches at least one allowed glob pattern.
fn cert_subject_matches(cert_der: &CertificateDer<'_>, allowed_patterns: &[String]) -> bool {
    let Ok((_, cert)) = X509Certificate::from_der(cert_der.as_ref()) else {
        return false;
    };

    // Check Subject CN
    if let Some(cn) = cert.subject().iter_common_name().next()
        && let Ok(cn_str) = cn.as_str()
    {
        for pattern in allowed_patterns {
            if glob_match(pattern, cn_str) {
                return true;
            }
        }
    }

    // Check SANs (DNS names and URIs)
    let Some(san_ext) = cert
        .extensions()
        .iter()
        .find(|e| e.oid == oid_registry::OID_X509_EXT_SUBJECT_ALT_NAME)
    else {
        return false;
    };

    let ParsedExtension::SubjectAlternativeName(san) = san_ext.parsed_extension() else {
        return false;
    };

    for name in &san.general_names {
        let value = match name {
            GeneralName::DNSName(dns) => *dns,
            GeneralName::URI(uri) => *uri,
            _ => continue,
        };
        for pattern in allowed_patterns {
            if glob_match(pattern, value) {
                return true;
            }
        }
    }

    false
}

/// Wraps a standard certificate verifier and additionally checks that the peer
/// certificate's Subject Common Name (CN) or Subject Alternative Names (DNS/URI)
/// match at least one allowed pattern. This provides authorization on top of mTLS.
#[derive(Debug)]
struct SubjectNameVerifier {
    inner: Arc<dyn ClientCertVerifier>,
    allowed_patterns: Vec<String>,
}

impl SubjectNameVerifier {
    fn cert_subject_matches(&self, cert_der: &CertificateDer<'_>) -> bool {
        cert_subject_matches(cert_der, &self.allowed_patterns)
    }
}

impl ClientCertVerifier for SubjectNameVerifier {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let result = self
            .inner
            .verify_client_cert(end_entity, intermediates, now)?;

        if !self.cert_subject_matches(end_entity) {
            // maps to an AccessDenied alert: the chain is valid but the
            // peer's identity is not authorized
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ));
        }

        Ok(result)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

fn glob_match(pattern: &str, value: &str) -> bool {
    // `?` is disabled as a wildcard so only `*` has special meaning in patterns.
    WildMatchPattern::<'*', '\0'>::new(pattern).matches(value)
}

/// Verifies server certificates for outbound fabric connections. Chain
/// validation is delegated to [`WebPkiServerVerifier`]; endpoint identity is
/// established by matching the server certificate's CN/SANs against
/// `allowed-subject-names` instead of strict hostname verification. This is
/// required for SPIFFE-style certificates (URI SANs only), where the dialed
/// host never matches a SAN, and gives the client the same authorization
/// guarantee the server side has: a peer holding a certificate from a shared
/// CA but with a foreign identity is rejected.
#[derive(Debug)]
struct SubjectNameServerVerifier {
    inner: Arc<WebPkiServerVerifier>,
    allowed_patterns: Vec<String>,
}

impl ServerCertVerifier for SubjectNameServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let result = match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(result) => result,
            // Hostname mismatch is expected when certificates carry identity
            // in URI SANs (e.g. SPIFFE); the subject-name check below is the
            // endpoint-identity check in that case. All other errors
            // (untrusted chain, expiry, revocation) remain fatal.
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. },
            )) => ServerCertVerified::assertion(),
            Err(e) => return Err(e),
        };

        // "*" is the documented CA-only trust opt-in: chain validation only,
        // no identity check. Skipping cert_subject_matches also covers certs
        // that carry neither a CN nor SANs.
        let ca_only = self.allowed_patterns.iter().any(|s| s == "*");
        if !ca_only && !cert_subject_matches(end_entity, &self.allowed_patterns) {
            // maps to an AccessDenied alert: the chain is valid but the
            // peer's identity is not authorized
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ));
        }

        Ok(result)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

fn build_client_config(
    materials: &RawTlsMaterials,
    allowed_subject_names: &[String],
    alpn_protocols: &[Vec<u8>],
) -> anyhow::Result<ClientConfig> {
    let provider = Arc::new(crypto_provider());
    let mut root_store = RootCertStore::empty();
    for (path, bytes) in materials.ca_files.iter().zip(&materials.ca_bytes) {
        for cert in parse_certs(path, bytes)? {
            root_store.add(cert)?;
        }
    }
    let webpki_verifier =
        WebPkiServerVerifier::builder_with_provider(Arc::new(root_store), Arc::clone(&provider))
            .build()?;

    // Unlike the server side, the wildcard cannot short-circuit to the raw
    // webpki verifier here: webpki enforces hostname matching, which fails for
    // SPIFFE URI-only or CN-only node certificates. CA-only trust ("*") means
    // chain validation without endpoint-identity checking, which is exactly
    // what SubjectNameServerVerifier does when the wildcard is present.
    let verifier: Arc<dyn ServerCertVerifier> = if allowed_subject_names.is_empty() {
        webpki_verifier
    } else {
        Arc::new(SubjectNameServerVerifier {
            inner: webpki_verifier,
            allowed_patterns: allowed_subject_names.to_vec(),
        })
    };

    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(PROTOCOL_VERSIONS)?
        .dangerous()
        .with_custom_certificate_verifier(verifier);

    let mut config = match &materials.identity {
        Some(identity) => {
            let certs = parse_certs(&identity.cert_file, &identity.cert_bytes)?;
            let key = parse_private_key(&identity.key_file, &identity.key_bytes)?;
            builder.with_client_auth_cert(certs, key).map_err(|e| {
                anyhow::anyhow!(
                    "Client certificate '{}' and key '{}' are not a valid pair: {e}",
                    identity.cert_file.display(),
                    identity.key_file.display()
                )
            })?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = alpn_protocols.to_vec();

    Ok(config)
}

fn parse_certs(path: &Path, pem: &[u8]) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let certs: Vec<_> = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|e| anyhow::anyhow!("Failed to parse certs from '{}': {e}", path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("No certificates found in '{}'", path.display());
    }
    Ok(certs)
}

fn parse_private_key(path: &Path, pem: &[u8]) -> anyhow::Result<PrivateKeyDer<'static>> {
    // Never format the underlying `pem::Error` directly: `IllegalSectionStart`
    // and `MissingSectionEnd` embed raw line bytes, which can leak private key
    // material into logs when a PEM is malformed (e.g. escaped `\n` on one line).
    PrivateKeyDer::from_pem_slice(pem).map_err(|err| {
        let reason = match err {
            rustls::pki_types::pem::Error::NoItemsFound => "no private key PEM block found",
            rustls::pki_types::pem::Error::IllegalSectionStart { .. } => {
                "malformed PEM section header"
            }
            rustls::pki_types::pem::Error::MissingSectionEnd { .. } => {
                "missing PEM section end marker"
            }
            rustls::pki_types::pem::Error::Base64Decode(_) => "invalid base64 encoding",
            rustls::pki_types::pem::Error::SectionTooLarge => "PEM section exceeds size limit",
            rustls::pki_types::pem::Error::Io(_) => "I/O error while reading PEM",
            _ => "invalid PEM format",
        };
        anyhow::anyhow!("No private key found in '{}': {reason}", path.display())
    })
}

#[cfg(test)]
fn load_certs(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    parse_certs(path, &read_file_blocking(path)?)
}

#[cfg(test)]
fn load_private_key(path: &Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    parse_private_key(path, &read_file_blocking(path)?)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::NamedTempFile;

    use rustls::{
        ClientConnection, ConnectionCommon, NamedGroup, ProtocolVersion, ServerConnection,
    };

    use super::*;

    // Self-signed test certificate + key (generated offline, EC P-256)
    const TEST_CERT: &str = r#"-----BEGIN CERTIFICATE-----
MIIBdTCCARqgAwIBAgIUAQIDBAUGBwgJCgsMDQ4PEBESExQwCgYIKoZIzj0EAwIw
EjEQMA4GA1UEAwwHdGVzdC1jYTAeFw0yNDA0MzAwMDAwMDBaFw0zNDA0MjgwMDAw
MDBaMBQxEjAQBgNVBAMMCXRlc3Qtbm9kZTBZMBMGByqGSM49AgEGCCqGSM49AwEH
A0IABHtGkk18+ZUhvjLe0AzepW99HycEceouY0YWceUwcMV+Hdm/krHsmbTCQQef
Q3lT0bx0CJGnQYLkrYkPRUGjUzBRMB0GA1UdDgQWBBTQu/Qkio4AQkynsBkVjQb
P0flaph8GA1UdIwQYMBaAFNC79CSKjgBCTKewGRWNBs/R+VqpMA8GA1UdEwEB/wQF
MAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIhAO5CxBzm5icP7LKGB3FHzAlj1yNRcaGS
PvHPIR3JXjBpAiEA6UQHfy8fV78BT3GCIZPMzNTBcj3K8MCQ3FT0BIh7RRk=
-----END CERTIFICATE-----"#;

    const TEST_KEY: &str = r#"-----BEGIN EC PRIVATE KEY-----
MHQCAQEEIBVf7EJa2YaU0LFuN5W7VMZBHVr7enCVlcXDK/T7pVVjoAcGBSuBBAAi
oWQDYgAEe0aSTXz5lSG+Mt7QDN6lb30fJwRx6i5jRhZx5TBwxX4d2b+SseyZtMJB
B59DeVPRvHQIkadBguStiQ9FQQ==
-----END EC PRIVATE KEY-----"#;

    fn write_temp_file(content: &str) -> NamedTempFile {
        let mut f = NamedTempFile::new().unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f.flush().unwrap();
        f
    }

    #[test]
    fn pem_loading() {
        let cert_file = write_temp_file(TEST_CERT);
        let certs = load_certs(cert_file.path()).unwrap();
        assert_eq!(certs.len(), 1);

        let err = load_certs(Path::new("/nonexistent/cert.pem")).unwrap_err();
        assert!(err.to_string().contains("Failed to read"));

        let empty_file = write_temp_file("");
        let err = load_certs(empty_file.path()).unwrap_err();
        assert!(err.to_string().contains("No certificates"));

        let key_file = write_temp_file(TEST_KEY);
        load_private_key(key_file.path()).unwrap();

        let err = load_private_key(Path::new("/nonexistent/key.pem")).unwrap_err();
        assert!(err.to_string().contains("Failed to read"));

        let no_key_file = write_temp_file("not a pem file at all\n");
        let err = load_private_key(no_key_file.path()).unwrap_err();
        assert!(err.to_string().contains("No private key"));
    }

    #[test]
    fn client_and_server_tls_configs_reject_mismatched_identity() {
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca_cert = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

        let node_params = rcgen::CertificateParams::new(vec!["node".to_owned()]).unwrap();
        let node_key = rcgen::KeyPair::generate().unwrap();
        let node_cert = node_params.signed_by(&node_key, &ca_cert).unwrap();
        // a different keypair than the one the certificate was issued for
        let wrong_key = rcgen::KeyPair::generate().unwrap();

        let cert_file = write_temp_file(&node_cert.pem());
        let key_file = write_temp_file(&wrong_key.serialize_pem());
        let ca_file = write_temp_file(&ca_cert.pem());

        let opts = FabricTlsOptions {
            mode: restate_types::config::TlsMode::Require,
            cert_file: cert_file.path().to_path_buf(),
            key_file: key_file.path().to_path_buf(),
            ca_files: vec![ca_file.path().to_path_buf()],
            require_client_auth: true,
            refresh_interval: restate_util_time::NonZeroFriendlyDuration::from_secs_unchecked(3600),
            allowed_subject_names: vec![],
        };

        let Err(err) = TlsClientConfig::from_fabric_options(&opts) else {
            panic!("mismatched cert/key pair must be rejected by the client config");
        };
        assert!(
            err.to_string().contains("not a valid pair"),
            "expected a client certificate/key mismatch error, got: {err}"
        );

        let ca_only = TlsClientConfig::new(None, &[ca_file.path()], &["*"])
            .expect("CA-only client config should be accepted");
        assert!(
            !ca_only
                .client_config()
                .client_auth_cert_resolver
                .has_certs()
        );

        // Server config must reject the mismatched pair as well.
        let Err(err) = TlsServerConfig::new(&opts) else {
            panic!("mismatched cert/key pair must be rejected");
        };
        let err = err.to_string().to_lowercase();
        assert!(
            err.contains("key"),
            "expected a private-key/certificate mismatch error, got: {err}"
        );
    }

    #[test]
    fn glob_matching() {
        for (pattern, value, expected) in [
            ("restate-node", "restate-node", true),
            ("restate-node", "other-node", false),
            ("spiffe://domain/*", "spiffe://domain/admin", true),
            ("spiffe://domain/*", "spiffe://domain/worker/staging", true),
            ("spiffe://domain/*", "spiffe://other/admin", false),
            ("spiffe://*/admin", "spiffe://domain/admin", true),
            ("spiffe://*/admin", "spiffe://domain/worker", false),
            ("restate-*", "restate-admin", true),
            ("restate-*", "restate-worker", true),
            ("restate-*", "other-admin", false),
            (
                "spiffe://*.pin220.com/restate-agents/*",
                "spiffe://svc.pin220.com/restate-agents/staging/admin",
                true,
            ),
            // `*` must backtrack so the literal suffix can still match.
            ("a*bc", "abcbc", true),
            (
                "spiffe://domain/*/admin",
                "spiffe://domain/admin/team/admin",
                true,
            ),
            ("a*bc", "abcb", false),
            // `?` has no special meaning in subject-name patterns.
            ("node?1", "node?1", true),
            ("node?1", "node-1", false),
        ] {
            assert_eq!(
                glob_match(pattern, value),
                expected,
                "pattern '{pattern}' against '{value}'"
            );
        }
    }

    fn generate_cert(cn: &str, san_uris: &[&str], san_dns: &[&str]) -> CertificateDer<'static> {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);

        let mut alt_names = Vec::new();
        for uri in san_uris {
            alt_names.push(rcgen::SanType::URI((*uri).try_into().unwrap()));
        }
        for dns in san_dns {
            alt_names.push(rcgen::SanType::DnsName((*dns).try_into().unwrap()));
        }
        params.subject_alt_names = alt_names;

        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();
        cert.der().clone()
    }

    fn make_verifier(patterns: &[&str]) -> SubjectNameVerifier {
        SubjectNameVerifier {
            inner: Arc::new(rustls::server::NoClientAuth),
            allowed_patterns: patterns.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    #[test]
    fn subject_verifier_matches_allowed_identities() {
        let spiffe_verifier = make_verifier(&["spiffe://svc.pin220.com/restate-agents/*"]);
        let matching_uri = generate_cert(
            "irrelevant-cn",
            &["spiffe://svc.pin220.com/restate-agents/staging/admin"],
            &[],
        );
        let non_matching_uri = generate_cert(
            "other-service",
            &["spiffe://svc.pin220.com/other-service/staging/worker"],
            &[],
        );
        let no_matching_identity = generate_cert("unrelated-cn", &[], &[]);
        assert!(spiffe_verifier.cert_subject_matches(&matching_uri));
        assert!(!spiffe_verifier.cert_subject_matches(&non_matching_uri));
        assert!(!spiffe_verifier.cert_subject_matches(&no_matching_identity));

        let dns_verifier = make_verifier(&["restate-*.internal"]);
        let matching_dns = generate_cert("irrelevant-cn", &[], &["restate-node1.internal"]);
        assert!(dns_verifier.cert_subject_matches(&matching_dns));

        let cn_verifier = make_verifier(&["restate-*"]);
        let matching_cn = generate_cert("restate-admin", &[], &[]);
        let matching_cn_with_other_san =
            generate_cert("restate-admin", &["spiffe://other/id"], &[]);
        let non_matching_cn = generate_cert("kafka-broker-1", &[], &[]);
        assert!(cn_verifier.cert_subject_matches(&matching_cn));
        assert!(cn_verifier.cert_subject_matches(&matching_cn_with_other_san));
        assert!(!cn_verifier.cert_subject_matches(&non_matching_cn));

        let multiple_patterns = make_verifier(&[
            "spiffe://svc.pin220.com/restate-agents/*/admin",
            "spiffe://svc.pin220.com/restate-agents/*/worker",
        ]);
        let admin_cert = generate_cert(
            "node",
            &["spiffe://svc.pin220.com/restate-agents/staging/admin"],
            &[],
        );
        let worker_cert = generate_cert(
            "node",
            &["spiffe://svc.pin220.com/restate-agents/staging/worker"],
            &[],
        );
        let other_cert = generate_cert(
            "node",
            &["spiffe://svc.pin220.com/restate-agents/staging/ingress"],
            &[],
        );
        assert!(multiple_patterns.cert_subject_matches(&admin_cert));
        assert!(multiple_patterns.cert_subject_matches(&worker_cert));
        assert!(!multiple_patterns.cert_subject_matches(&other_cert));
    }

    /// End-to-end test of the client-side server-cert verifier with a real
    /// CA-signed chain: a SPIFFE-style cert (URI SAN only, no hostname match)
    /// must be accepted when its subject matches an allowed pattern, and
    /// rejected when it does not — even though it chains to a trusted CA.
    #[test]
    fn server_verifier_enforces_subject_patterns_with_spiffe_certs() {
        install_default_crypto_provider();

        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "test-ca");
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca_cert = rcgen::CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();

        let sign_leaf = |spiffe_id: &str| -> CertificateDer<'static> {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.subject_alt_names = vec![rcgen::SanType::URI(spiffe_id.try_into().unwrap())];
            let key = rcgen::KeyPair::generate().unwrap();
            params.signed_by(&key, &ca_cert).unwrap().der().clone()
        };

        let mut root_store = RootCertStore::empty();
        root_store.add(ca_cert.der().clone()).unwrap();
        let verifier = SubjectNameServerVerifier {
            inner: WebPkiServerVerifier::builder(Arc::new(root_store))
                .build()
                .unwrap(),
            allowed_patterns: vec!["spiffe://domain/restate/*".to_owned()],
        };

        let server_name = ServerName::try_from("192.168.1.1").unwrap();
        let now = UnixTime::now();

        // Trusted chain + matching subject → accepted despite hostname mismatch
        let good = sign_leaf("spiffe://domain/restate/node-1");
        assert!(
            verifier
                .verify_server_cert(&good, &[], &server_name, &[], now)
                .is_ok()
        );

        // Trusted chain + non-matching subject → rejected (shared-CA scenario)
        let bad = sign_leaf("spiffe://domain/other-service/node-1");
        assert!(
            verifier
                .verify_server_cert(&bad, &[], &server_name, &[], now)
                .is_err()
        );

        // Untrusted chain (self-signed) → rejected regardless of subject
        let self_signed = generate_cert("x", &["spiffe://domain/restate/node-1"], &[]);
        assert!(
            verifier
                .verify_server_cert(&self_signed, &[], &server_name, &[], now)
                .is_err()
        );

        // Wildcard = CA-only trust: any identity from the trusted CA is
        // accepted despite the hostname mismatch, but chain validation still
        // applies (self-signed remains rejected).
        let ca_only = SubjectNameServerVerifier {
            inner: verifier.inner,
            allowed_patterns: vec!["*".to_owned()],
        };
        let foreign = sign_leaf("spiffe://domain/other-service/node-1");
        assert!(
            ca_only
                .verify_server_cert(&foreign, &[], &server_name, &[], now)
                .is_ok()
        );
        assert!(
            ca_only
                .verify_server_cert(&self_signed, &[], &server_name, &[], now)
                .is_err()
        );
    }

    struct TestPki {
        cert: CertificateDer<'static>,
        key: rustls::pki_types::PrivateKeyDer<'static>,
        roots: Arc<RootCertStore>,
    }

    /// Self-signed certificate for `localhost` plus a root store trusting it.
    fn test_pki() -> TestPki {
        let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        TestPki {
            cert: cert.der().clone(),
            key: rustls::pki_types::PrivateKeyDer::Pkcs8(
                rustls::pki_types::PrivatePkcs8KeyDer::from(key_pair.serialize_der()),
            ),
            roots: Arc::new(roots),
        }
    }

    fn policy_server_config(pki: &TestPki) -> ServerConfig {
        ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(PROTOCOL_VERSIONS)
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![pki.cert.clone()], pki.key.clone_key())
            .unwrap()
    }

    fn client_config_with(
        provider: CryptoProvider,
        versions: &[&'static rustls::SupportedProtocolVersion],
        roots: Arc<RootCertStore>,
    ) -> ClientConfig {
        ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth()
    }

    /// Moves all pending TLS records from `from` to `to`.
    fn transfer(
        from: &mut ConnectionCommon<impl rustls::SideData>,
        to: &mut ConnectionCommon<impl rustls::SideData>,
    ) -> anyhow::Result<bool> {
        let mut buf = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut buf)?;
        }
        if buf.is_empty() {
            return Ok(false);
        }
        let mut reader = buf.as_slice();
        while !reader.is_empty() {
            to.read_tls(&mut reader)?;
        }
        to.process_new_packets()?;
        Ok(true)
    }

    /// Runs an in-memory handshake between a policy client and the given server.
    fn policy_handshake(
        client_config: ClientConfig,
        server_config: ServerConfig,
    ) -> (ClientConnection, ServerConnection) {
        let server_name = ServerName::try_from("localhost").unwrap();
        let mut client = ClientConnection::new(Arc::new(client_config), server_name).unwrap();
        let mut server = ServerConnection::new(Arc::new(server_config)).unwrap();

        for _ in 0..16 {
            let mut progressed = transfer(&mut client, &mut server).unwrap();
            progressed |= transfer(&mut server, &mut client).unwrap();
            if !client.is_handshaking() && !server.is_handshaking() {
                return (client, server);
            }
            assert!(progressed, "in-memory TLS handshake stalled");
        }
        panic!("in-memory TLS handshake did not complete");
    }

    fn x25519_only_provider() -> CryptoProvider {
        CryptoProvider {
            kx_groups: vec![kx_group::X25519],
            ..crypto_provider()
        }
    }

    /// The policy client and server agree on TLS 1.3 and the hybrid post-quantum
    /// group that the policy offers first.
    #[test]
    fn policy_negotiates_post_quantum_group_first() {
        let pki = test_pki();
        let client_config =
            client_config_with(crypto_provider(), PROTOCOL_VERSIONS, Arc::clone(&pki.roots));
        let (client, server) = policy_handshake(client_config, policy_server_config(&pki));

        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        assert_eq!(server.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        assert_eq!(
            client
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            Some(NamedGroup::X25519MLKEM768)
        );
    }

    /// Classical peers remain interoperable with the policy server: an X25519-only
    /// TLS 1.3 client and a TLS 1.2 client both connect.
    #[test]
    fn policy_server_accepts_classical_clients() {
        let pki = test_pki();

        let tls13_client = client_config_with(
            x25519_only_provider(),
            &[&rustls::version::TLS13],
            Arc::clone(&pki.roots),
        );
        let (client, _server) = policy_handshake(tls13_client, policy_server_config(&pki));
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        assert_eq!(
            client
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            Some(NamedGroup::X25519)
        );

        let tls12_client = client_config_with(
            x25519_only_provider(),
            &[&rustls::version::TLS12],
            Arc::clone(&pki.roots),
        );
        let (client, _server) = policy_handshake(tls12_client, policy_server_config(&pki));
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_2));
    }

    /// Mixed-policy interop: the pre-policy aws-lc-rs defaults still talk to a policy
    /// server, and a policy client still talks to a classical-only server.
    #[test]
    fn mixed_policy_peers_interoperate() {
        let pki = test_pki();

        let default_client = client_config_with(
            rustls::crypto::aws_lc_rs::default_provider(),
            PROTOCOL_VERSIONS,
            Arc::clone(&pki.roots),
        );
        let (client, _server) = policy_handshake(default_client, policy_server_config(&pki));
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));

        let classical_server =
            ServerConfig::builder_with_provider(Arc::new(x25519_only_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![pki.cert.clone()], pki.key.clone_key())
                .unwrap();
        let policy_client =
            client_config_with(crypto_provider(), PROTOCOL_VERSIONS, Arc::clone(&pki.roots));
        let (client, _server) = policy_handshake(policy_client, classical_server);
        assert_eq!(
            client
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            Some(NamedGroup::X25519)
        );
    }

    // ------------------------------------------------------------------
    // ServerTlsSpec / TlsServerConfig startup and hot-reload tests.
    // ------------------------------------------------------------------

    struct TestDir {
        dir: std::path::PathBuf,
        _tempdir: tempfile::TempDir,
    }

    impl TestDir {
        fn new() -> Self {
            let tempdir = restate_test_util::tempdir().expect("tempdir");
            Self {
                dir: tempdir.path().to_path_buf(),
                _tempdir: tempdir,
            }
        }

        fn write(&self, name: &str, contents: &str) -> PathBuf {
            let path = self.dir.join(name);
            std::fs::write(&path, contents).unwrap();
            path
        }

        fn spec(&self, cert: &Path, key: &Path, ca: &Path) -> ServerTlsSpec {
            ServerTlsSpec {
                listener: "test",
                cert_file: cert.to_path_buf(),
                key_file: key.to_path_buf(),
                ca_files: vec![ca.to_path_buf()],
                require_client_auth: false,
                allowed_subject_names: vec![],
                refresh_interval: Duration::from_secs(1),
                alpn_protocols: vec![b"h2".to_vec()],
            }
        }
    }

    struct Pki {
        ca: rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
    }

    impl Pki {
        fn new() -> Self {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let key = rcgen::KeyPair::generate().unwrap();
            Self {
                ca: rcgen::CertifiedIssuer::self_signed(params, key).unwrap(),
            }
        }

        fn leaf(&self, _cn: &str) -> (String, String) {
            let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.ca).unwrap();
            (cert.pem(), key.serialize_pem())
        }

        fn ca_pem(&self) -> String {
            self.ca.pem()
        }

        /// Leaf certificate whose validity window already ended.
        fn expired_leaf(&self) -> (String, String) {
            let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            params.not_before = rcgen::date_time_ymd(2020, 1, 1);
            params.not_after = rcgen::date_time_ymd(2021, 1, 1);
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.ca).unwrap();
            (cert.pem(), key.serialize_pem())
        }
    }

    /// Digest of the materials currently served by `config`.
    fn served_digest(config: &TlsServerConfig) -> [u8; 32] {
        config.current_digest()
    }

    /// Catches: accepting missing/garbage/mismatched materials at startup
    /// (startup must fail with the offending path), and rejecting expired
    /// certificates at startup (must warn and serve them instead).
    #[tokio::test]
    async fn startup_validates_materials_and_tolerates_expired_cert() {
        let pki = Pki::new();
        let dir = TestDir::new();
        let ca = dir.write("ca.pem", &pki.ca_pem());
        let (cert_pem, key_pem) = pki.leaf("node");
        let cert = dir.write("tls.crt", &cert_pem);
        let key = dir.write("tls.key", &key_pem);

        let spec = dir.spec(&cert, &key, &ca);
        TlsServerConfig::from_spec(&spec).expect("valid materials must load");

        // Server-only listeners without client auth never read the CA files, so
        // a stale/unmounted CA path must not block startup or rotation.
        let mut unused_ca = dir.spec(&cert, &key, &dir.dir.join("absent-ca.pem"));
        assert!(!unused_ca.require_client_auth);
        let unused_ca_server =
            TlsServerConfig::from_spec(&unused_ca).expect("unused CA path must be ignored");
        let mut reloader = TlsReloader {
            spec: unused_ca.clone(),
            server: unused_ca_server.clone(),
            with_client: false,
        };
        assert!(!reloader.reload_once().await.unwrap());
        // `require_client_auth` listeners still fail loudly on a missing CA.
        unused_ca.require_client_auth = true;
        reloader.spec = unused_ca;
        assert!(reloader.reload_once().await.is_err());

        let missing = dir.spec(&dir.dir.join("absent.crt"), &key, &ca);
        let Err(missing) = TlsServerConfig::from_spec(&missing) else {
            panic!("missing certificate file must fail startup");
        };
        assert!(
            missing.to_string().contains("absent.crt"),
            "error must name the path: {missing}"
        );

        let garbage_cert = dir.write("garbage.crt", "not a pem file\n");
        let garbage = dir.spec(&garbage_cert, &key, &ca);
        assert!(TlsServerConfig::from_spec(&garbage).is_err());

        let other_key = dir.write("other.key", &Pki::new().leaf("other").1);
        let mismatched = dir.spec(&cert, &other_key, &ca);
        let Err(mismatched) = TlsServerConfig::from_spec(&mismatched) else {
            panic!("mismatched certificate/key pair must fail startup");
        };
        assert!(
            mismatched.to_string().contains("not a valid pair"),
            "got: {mismatched}"
        );

        let (expired_pem, expired_key) = pki.expired_leaf();
        let expired_cert = dir.write("expired.crt", &expired_pem);
        let expired_key = dir.write("expired.key", &expired_key);
        let expired = dir.spec(&expired_cert, &expired_key, &ca);
        let config =
            TlsServerConfig::from_spec(&expired).expect("expired certs must still be served");
        assert!(config.not_after() < now_unix_secs());
    }

    /// Catches: rebuilding configurations on every tick (a rebuild churns the
    /// rustls config and logs), and losing the currently served certificate when
    /// the files on disk become corrupt. A corrupt write must never take the
    /// listener down; the subsequent valid write must recover.
    #[tokio::test]
    async fn reloader_skips_unchanged_and_keeps_serving_through_corruption() {
        let pki = Pki::new();
        let dir = TestDir::new();
        let ca = dir.write("ca.pem", &pki.ca_pem());
        let (cert_pem, key_pem) = pki.leaf("first");
        let cert = dir.write("tls.crt", &cert_pem);
        let key = dir.write("tls.key", &key_pem);
        let spec = dir.spec(&cert, &key, &ca);
        let server = TlsServerConfig::from_spec(&spec).unwrap();
        let reloader = TlsReloader {
            spec,
            server: server.clone(),
            with_client: false,
        };

        let first_leaf = served_digest(&server);
        let first_not_after = server.not_after();
        for _ in 0..3 {
            assert!(
                !reloader.reload_once().await.unwrap(),
                "unchanged files must not rebuild the configuration"
            );
        }
        assert_eq!(served_digest(&server), first_leaf);

        // Deleted key: reload fails, the old certificate keeps being served.
        std::fs::remove_file(&key).unwrap();
        assert!(reloader.reload_once().await.is_err());
        assert_eq!(served_digest(&server), first_leaf);
        assert_eq!(server.not_after(), first_not_after);

        // Truncated PEM for the same certificate file is equally rejected.
        std::fs::write(&key, &key_pem).unwrap();
        std::fs::write(&cert, "-----BEGIN CERTIFICATE-----\ntruncated\n").unwrap();
        assert!(reloader.reload_once().await.is_err());
        assert_eq!(served_digest(&server), first_leaf);

        // A valid new pair is picked up again.
        let (new_pem, new_key) = pki.leaf("second");
        std::fs::write(&cert, &new_pem).unwrap();
        std::fs::write(&key, &new_key).unwrap();
        assert!(reloader.reload_once().await.unwrap());
        assert_ne!(served_digest(&server), first_leaf);
    }

    /// Connector that trusts the CA in `ca_pem`.
    use tokio_util::either::Either;

    use restate_types::config::TlsMode;

    fn ca_connector(ca_pem: &str) -> TlsConnector {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots.add(cert.unwrap()).unwrap();
        }
        let config = ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(PROTOCOL_VERSIONS)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        TlsConnector::from(Arc::new(config))
    }

    /// Spawns a TLS-only echo server whose certificate comes from `tls`.
    async fn spawn_echo_server(
        tls: crate::network::net_util::ListenerTls,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let tls = tls.clone();
                tokio::spawn(async move {
                    let Ok(Some(Either::Left(mut stream))) =
                        crate::network::net_util::negotiate_tcp_transport(
                            stream,
                            Some(&tls),
                            std::future::pending(),
                        )
                        .await
                    else {
                        return;
                    };
                    let mut buf = [0u8; 4];
                    while tokio::io::AsyncReadExt::read_exact(&mut stream, &mut buf)
                        .await
                        .is_ok()
                    {
                        let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, &buf).await;
                    }
                });
            }
        });
        (addr, handle)
    }

    async fn connect_tls(
        addr: std::net::SocketAddr,
        connector: &TlsConnector,
    ) -> tokio_rustls::client::TlsStream<tokio::net::TcpStream> {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        connector
            .connect(ServerName::try_from("localhost").unwrap(), stream)
            .await
            .expect("TLS handshake must succeed")
    }

    fn peer_leaf(
        stream: &tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    ) -> CertificateDer<'static> {
        stream.get_ref().1.peer_certificates().unwrap()[0].clone()
    }

    async fn echo_roundtrip(
        stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
        payload: &[u8; 4],
    ) {
        tokio::io::AsyncWriteExt::write_all(stream, payload)
            .await
            .unwrap();
        let mut buf = [0u8; 4];
        tokio::io::AsyncReadExt::read_exact(stream, &mut buf)
            .await
            .unwrap();
        assert_eq!(&buf, payload, "echoed payload must match");
    }

    /// Catches: caching the `TlsAcceptor` (or the certificate) outside the
    /// `ArcSwap`, which would keep serving the old leaf after a Kubernetes
    /// `..data` symlink swap, and dropping already-established connections
    /// during a reload.
    #[tokio::test]
    async fn reloader_follows_symlinked_data_directory_swap() {
        let pki = Pki::new();
        let dir = TestDir::new();
        let ca_pem = pki.ca_pem();
        let ca = dir.write("ca.pem", &ca_pem);

        let generation = |name: &str| -> PathBuf {
            let gen_dir = dir.dir.join(name);
            std::fs::create_dir_all(&gen_dir).unwrap();
            let (cert_pem, key_pem) = pki.leaf(name);
            std::fs::write(gen_dir.join("tls.crt"), cert_pem).unwrap();
            std::fs::write(gen_dir.join("tls.key"), key_pem).unwrap();
            gen_dir
        };
        let gen1 = generation("v1");
        let gen2 = generation("v2");

        let link = dir.dir.join("..data");
        std::os::unix::fs::symlink(&gen1, &link).unwrap();
        let cert = dir.dir.join("..data/tls.crt");
        let key = dir.dir.join("..data/tls.key");
        let spec = dir.spec(&cert, &key, &ca);
        let server = TlsServerConfig::from_spec(&spec).unwrap();
        let listener_tls =
            crate::network::net_util::ListenerTls::new(server.clone(), TlsMode::Require, "test");
        let (addr, _server_task) = spawn_echo_server(listener_tls).await;
        let connector = ca_connector(&ca_pem);

        // Connection A is established before the rotation.
        let mut conn_a = connect_tls(addr, &connector).await;
        let leaf_a = peer_leaf(&conn_a);
        echo_roundtrip(&mut conn_a, b"ping").await;

        // Atomic symlink swap, as performed by the kubelet.
        let tmp_link = dir.dir.join("..data_tmp");
        std::os::unix::fs::symlink(&gen2, &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &link).unwrap();

        let reloader = TlsReloader {
            spec,
            server: server.clone(),
            with_client: false,
        };
        assert!(reloader.reload_once().await.unwrap());

        // New connections are served the new leaf...
        let mut conn_b = connect_tls(addr, &connector).await;
        let leaf_b = peer_leaf(&conn_b);
        assert_ne!(
            leaf_a, leaf_b,
            "new connections must be served the new certificate"
        );
        echo_roundtrip(&mut conn_b, b"pong").await;
        // ...and the already-open connection keeps working uninterrupted.
        echo_roundtrip(&mut conn_a, b"pong").await;
    }

    fn fabric_options(dir: &TestDir) -> FabricTlsOptions {
        FabricTlsOptions {
            mode: TlsMode::Require,
            cert_file: dir.dir.join("tls.crt"),
            key_file: dir.dir.join("tls.key"),
            ca_files: vec![dir.dir.join("ca.pem")],
            require_client_auth: true,
            refresh_interval: restate_util_time::NonZeroFriendlyDuration::from_secs_unchecked(60),
            allowed_subject_names: vec!["*".to_owned()],
        }
    }

    async fn handshake_rejected(addr: std::net::SocketAddr, connector: &TlsConnector) -> bool {
        let Ok(stream) = tokio::net::TcpStream::connect(addr).await else {
            return true;
        };
        let Ok(mut stream) = connector
            .connect(ServerName::try_from("localhost").unwrap(), stream)
            .await
        else {
            return true;
        };
        // TLS 1.3 finishes the client-visible handshake before the client
        // certificate is verified, so the rejection surfaces on the first read.
        let mut buf = [0u8; 1];
        matches!(
            tokio::time::timeout(
                Duration::from_secs(5),
                tokio::io::AsyncReadExt::read(&mut stream, &mut buf)
            )
            .await,
            Ok(Err(_))
        )
    }

    /// Catches: swapping the fabric server and client configurations from
    /// different snapshots (a reload would leave a momentarily unusable pair),
    /// and pairing the new server certificate with the old CA.
    #[tokio::test]
    async fn fabric_reloader_rotates_server_and_client_together() {
        let old_ca = Pki::new();
        let new_ca = Pki::new();
        let dir = TestDir::new();
        let ca = dir.write("ca.pem", &old_ca.ca_pem());
        let (cert_pem, key_pem) = old_ca.leaf("node");
        dir.write("tls.crt", &cert_pem);
        dir.write("tls.key", &key_pem);

        let opts = fabric_options(&dir);
        let (server, client) = TlsServerConfig::new_fabric_pair(&opts).unwrap();
        let listener_tls =
            crate::network::net_util::ListenerTls::new(server.clone(), TlsMode::Require, "fabric");
        let (addr, _server_task) = spawn_echo_server(listener_tls).await;

        // The old pair is mutually consistent: mTLS works.
        let mut conn = connect_tls(addr, &client.tls_connector()).await;
        echo_roundtrip(&mut conn, b"old!").await;

        // A client presenting an identity from the old CA while trusting the
        // NEW server CA: this ensures handshake failure proves server-side
        // rejection of the old client CA rather than client-side rejection of
        // the new server certificate.
        let stale_dir = dir.dir.join("stale");
        std::fs::create_dir_all(&stale_dir).unwrap();
        std::fs::write(stale_dir.join("ca.pem"), new_ca.ca_pem()).unwrap();
        std::fs::write(stale_dir.join("tls.crt"), &cert_pem).unwrap();
        std::fs::write(stale_dir.join("tls.key"), &key_pem).unwrap();
        let stale = TlsClientConfig::new(
            Some(ClientIdentityFiles {
                cert_file: &stale_dir.join("tls.crt"),
                key_file: &stale_dir.join("tls.key"),
            }),
            &[stale_dir.join("ca.pem")],
            &["*"],
        )
        .unwrap();

        // Rotate the CA and the leaf to a disjoint generation.
        let (new_cert_pem, new_key_pem) = new_ca.leaf("node");
        std::fs::write(&ca, new_ca.ca_pem()).unwrap();
        std::fs::write(dir.dir.join("tls.crt"), new_cert_pem).unwrap();
        std::fs::write(dir.dir.join("tls.key"), new_key_pem).unwrap();

        let reloader = TlsReloader {
            spec: ServerTlsSpec::from_fabric_options(&opts),
            server: server.clone(),
            with_client: true,
        };
        assert!(reloader.reload_once().await.unwrap());

        // The same handles now speak the new generation end-to-end.
        let mut conn = connect_tls(addr, &client.tls_connector()).await;
        echo_roundtrip(&mut conn, b"new!").await;

        // A client from the old CA (even though it trusts the new server CA)
        // must be rejected by the server.
        assert!(
            handshake_rejected(addr, &stale.tls_connector()).await,
            "server must reject client certificates from the previous CA generation"
        );
    }

    /// Catches: formatting `rustls::pki_types::pem::Error` verbatim on private
    /// key parse errors, which copies malformed `BEGIN` lines (including
    /// single-line escaped-newline secrets) into error messages and logs.
    #[test]
    fn malformed_private_key_error_does_not_leak_key_bytes() {
        let secret = "SUPER_SECRET_KEY_MATERIAL_DO_NOT_LOG";
        let malformed =
            format!("-----BEGIN PRIVATE KEY-----\\n{secret}\\n-----END PRIVATE KEY-----");
        let err = parse_private_key(Path::new("/certs/tls.key"), malformed.as_bytes()).unwrap_err();
        let rendered = err.to_string();
        assert!(
            rendered.contains("/certs/tls.key"),
            "error should name the key file path: {rendered}"
        );
        assert!(
            !rendered.contains(secret),
            "private key bytes must never appear in error output: {rendered}"
        );
    }
}
