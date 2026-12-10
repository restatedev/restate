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
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use arc_swap::ArcSwap;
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
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{info, warn};
use wildmatch::WildMatchPattern;
use x509_parser::prelude::*;

use restate_types::config::FabricTlsOptions;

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

/// Holds hot-swappable TLS material for outbound fabric connections.
#[derive(Clone)]
pub struct TlsClientConfig {
    client_config: Arc<ArcSwap<ClientConfig>>,
}

impl TlsClientConfig {
    /// A `None` identity yields a server-auth-only configuration (sufficient
    /// for clusters with `require-client-auth = false`).
    pub fn new<S: AsRef<str>>(
        identity: Option<ClientIdentityFiles<'_>>,
        ca_files: &[impl AsRef<Path>],
        allowed_subject_names: &[S],
    ) -> anyhow::Result<Self> {
        let client = build_client_config(identity, ca_files, allowed_subject_names)?;
        Ok(Self {
            client_config: Arc::new(ArcSwap::from_pointee(client)),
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
        self.client_config.load_full()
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

/// Holds a hot-swappable TLS configuration for inbound fabric connections.
#[derive(Clone)]
pub struct TlsServerConfig {
    server_config: Arc<ArcSwap<ServerConfig>>,
}

impl TlsServerConfig {
    pub fn new(opts: &FabricTlsOptions) -> anyhow::Result<Self> {
        let server = build_server_config(opts)?;
        Ok(Self {
            server_config: Arc::new(ArcSwap::from_pointee(server)),
        })
    }

    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.server_config.load_full()
    }

    pub fn tls_acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.server_config())
    }
}

/// Spawns a background task that periodically reloads the client and server
/// TLS configurations from disk. The task is managed by the `TaskCenter` and
/// is cancelled on system shutdown.
pub fn spawn_reloader(
    opts: FabricTlsOptions,
    server_config: &TlsServerConfig,
    client_config: &TlsClientConfig,
    interval: Duration,
) -> Result<TaskId, ShutdownError> {
    let server_config = Arc::clone(&server_config.server_config);
    let client_config = Arc::clone(&client_config.client_config);

    TaskCenter::spawn(
        TaskKind::Background,
        "fabric-tls-cert-reloader",
        async move {
            let mut cancelled = std::pin::pin!(cancellation_watcher());
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // skip first immediate tick
            loop {
                tokio::select! {
                    _ = &mut cancelled => return Ok(()),
                    _ = ticker.tick() => {}
                }
                let new_server = match build_server_config(&opts) {
                    Ok(new_server) => new_server,
                    Err(e) => {
                        warn!("Failed to reload fabric TLS server certificates: {e}");
                        continue;
                    }
                };
                let new_client = match build_client_config(
                    Some(ClientIdentityFiles {
                        cert_file: &opts.cert_file,
                        key_file: &opts.key_file,
                    }),
                    &opts.ca_files,
                    &opts.allowed_subject_names,
                ) {
                    Ok(new_client) => new_client,
                    Err(e) => {
                        warn!("Failed to reload fabric TLS client certificates: {e}");
                        continue;
                    }
                };

                server_config.store(Arc::new(new_server));
                client_config.store(Arc::new(new_client));
                info!("Fabric TLS server and client certificates reloaded");
            }
        },
    )
}

fn build_server_config(opts: &FabricTlsOptions) -> anyhow::Result<ServerConfig> {
    let certs = load_certs(&opts.cert_file)?;
    let key = load_private_key(&opts.key_file)?;

    let provider = Arc::new(crypto_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(PROTOCOL_VERSIONS)?;

    let builder = if opts.require_client_auth {
        let mut root_store = RootCertStore::empty();
        for ca_path in &opts.ca_files {
            for cert in load_certs(ca_path)? {
                root_store.add(cert)?;
            }
        }
        let webpki_verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider).build()?;

        // Any list containing "*" matches every subject, so the verifier would
        // be pure overhead. An empty list is rejected by validate() when client
        // auth is on; tolerated here for direct construction in tests.
        let ca_only_trust = opts.allowed_subject_names.is_empty()
            || opts.allowed_subject_names.iter().any(|s| s == "*");
        if ca_only_trust {
            builder.with_client_cert_verifier(webpki_verifier)
        } else {
            let san_verifier = SubjectNameVerifier {
                inner: webpki_verifier,
                allowed_patterns: opts.allowed_subject_names.clone(),
            };
            builder.with_client_cert_verifier(Arc::new(san_verifier))
        }
    } else {
        builder.with_no_client_auth()
    };

    let mut config = builder.with_single_cert(certs, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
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

fn build_client_config<S: AsRef<str>>(
    identity: Option<ClientIdentityFiles<'_>>,
    ca_files: &[impl AsRef<Path>],
    allowed_subject_names: &[S],
) -> anyhow::Result<ClientConfig> {
    let provider = Arc::new(crypto_provider());
    let mut root_store = RootCertStore::empty();
    for ca_path in ca_files {
        for cert in load_certs(ca_path.as_ref())? {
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
            allowed_patterns: allowed_subject_names
                .iter()
                .map(|name| name.as_ref().to_owned())
                .collect(),
        })
    };

    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(PROTOCOL_VERSIONS)?
        .dangerous()
        .with_custom_certificate_verifier(verifier);

    let mut config = match identity {
        Some(ClientIdentityFiles {
            cert_file,
            key_file,
        }) => {
            let certs = load_certs(cert_file)?;
            let key = load_private_key(key_file)?;
            builder.with_client_auth_cert(certs, key).map_err(|e| {
                anyhow::anyhow!(
                    "Client certificate '{}' and key '{}' are not a valid pair: {e}",
                    cert_file.display(),
                    key_file.display()
                )
            })?
        }
        None => builder.with_no_client_auth(),
    };
    config.alpn_protocols = vec![b"h2".to_vec()];

    Ok(config)
}

fn load_certs(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|e| anyhow::anyhow!("Failed to open cert file '{}': {e}", path.display()))?
        .collect::<Result<_, _>>()
        .map_err(|e| anyhow::anyhow!("Failed to parse certs from '{}': {e}", path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("No certificates found in '{}'", path.display());
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> anyhow::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|e| anyhow::anyhow!("No private key found in '{}': {e}", path.display()))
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
        assert!(err.to_string().contains("Failed to open"));

        let empty_file = write_temp_file("");
        let err = load_certs(empty_file.path()).unwrap_err();
        assert!(err.to_string().contains("No certificates"));

        let key_file = write_temp_file(TEST_KEY);
        load_private_key(key_file.path()).unwrap();

        let err = load_private_key(Path::new("/nonexistent/key.pem")).unwrap_err();
        assert!(err.to_string().contains("No private key"));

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
}
