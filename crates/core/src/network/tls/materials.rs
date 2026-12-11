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
use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use sha2::{Digest, Sha256};
use x509_parser::prelude::*;
use zeroize::Zeroizing;

use restate_types::config::TlsVersion;

use super::ServerTlsSpec;
use super::policy::{crypto_provider, protocol_versions};
use super::verifier::{SubjectNameClientVerifier, SubjectNameServerVerifier};

/// PEM identity read from disk in one snapshot. Private key bytes are zeroized
/// on drop as soon as the rustls configuration is constructed.
pub(super) struct RawIdentity {
    cert_file: PathBuf,
    key_file: PathBuf,
    cert_bytes: Vec<u8>,
    key_bytes: Zeroizing<Vec<u8>>,
}

impl RawIdentity {
    pub(super) fn read_blocking(cert_file: &Path, key_file: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            cert_file: cert_file.to_owned(),
            key_file: key_file.to_owned(),
            cert_bytes: read_file_blocking(cert_file)?,
            key_bytes: Zeroizing::new(read_file_blocking(key_file)?),
        })
    }

    async fn read(cert_file: &Path, key_file: &Path) -> anyhow::Result<Self> {
        Ok(Self {
            cert_file: cert_file.to_owned(),
            key_file: key_file.to_owned(),
            cert_bytes: read_file(cert_file).await?,
            key_bytes: Zeroizing::new(read_file(key_file).await?),
        })
    }
}

pub(super) struct RawTlsMaterials {
    identity: Option<RawIdentity>,
    ca_files: Vec<PathBuf>,
    ca_bytes: Vec<Vec<u8>>,
}

impl RawTlsMaterials {
    pub(super) fn read_blocking(
        identity: Option<RawIdentity>,
        ca_files: &[&Path],
    ) -> anyhow::Result<Self> {
        let mut ca = Vec::with_capacity(ca_files.len());
        for path in ca_files {
            ca.push((path.to_path_buf(), read_file_blocking(path)?));
        }
        Ok(Self::assemble(identity, ca))
    }

    /// Reads a listener's materials synchronously (startup path). Unused CA
    /// paths are skipped when client auth is off and no fabric client is built.
    pub(super) fn read_blocking_for(
        spec: &ServerTlsSpec,
        with_client: bool,
    ) -> anyhow::Result<Self> {
        let identity = Some(RawIdentity::read_blocking(&spec.cert_file, &spec.key_file)?);
        let ca_files: Vec<&Path> = if include_cas(spec, with_client) {
            spec.ca_files.iter().map(PathBuf::as_path).collect()
        } else {
            Vec::new()
        };
        Self::read_blocking(identity, &ca_files)
    }

    /// Reads cert, key, and (when applicable) every CA file from a single
    /// filesystem generation by verifying that the canonical target of every
    /// file is unchanged before and after the reads. A Kubernetes `..data`
    /// symlink swap landing mid-read changes at least one canonical path and
    /// triggers a retry, even when the leaf cert was unchanged across a CA rotation.
    pub(super) async fn read_consistent_snapshot(
        spec: &ServerTlsSpec,
        with_client: bool,
    ) -> anyhow::Result<(Self, [u8; 32])> {
        const MAX_ATTEMPTS: usize = 3;
        for attempt in 0..MAX_ATTEMPTS {
            let before = canonical_targets(spec, with_client).await?;
            let materials = Self::read(spec, with_client).await?;
            let after = canonical_targets(spec, with_client).await?;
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

    /// Length-framed SHA-256 over every file that influences the built configs,
    /// preventing concatenation ambiguity from masking a change.
    pub(super) fn digest(&self) -> [u8; 32] {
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

    pub(super) fn leaf_not_after(&self) -> anyhow::Result<i64> {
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

pub(super) fn include_cas(spec: &ServerTlsSpec, with_client: bool) -> bool {
    spec.require_client_auth || with_client
}

async fn canonical_targets(
    spec: &ServerTlsSpec,
    with_client: bool,
) -> anyhow::Result<Vec<PathBuf>> {
    let mut paths = vec![&spec.cert_file, &spec.key_file];
    if include_cas(spec, with_client) {
        paths.extend(spec.ca_files.iter());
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

fn read_file_blocking(path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| anyhow::anyhow!("Failed to read '{}': {e}", path.display()))
}

async fn read_file(path: &Path) -> anyhow::Result<Vec<u8>> {
    tokio::fs::read(path)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to read '{}': {e}", path.display()))
}

pub(super) fn build_server_config(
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
        .with_protocol_versions(protocol_versions(spec.min_version))?;

    let builder = if spec.require_client_auth {
        if spec.allowed_subject_names.is_empty() {
            anyhow::bail!(
                "[{}] require-client-auth is true but allowed-subject-names is empty; \
                 use [\"*\"] to explicitly allow any client certificate signed by the CA",
                spec.listener
            );
        }
        let root_store = build_root_store(&materials.ca_files, &materials.ca_bytes)?;
        let webpki_verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider).build()?;

        if spec.allowed_subject_names.iter().any(|s| s == "*") {
            builder.with_client_cert_verifier(webpki_verifier)
        } else {
            let san_verifier = SubjectNameClientVerifier {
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

pub(super) fn build_client_config(
    materials: &RawTlsMaterials,
    allowed_subject_names: &[String],
    alpn_protocols: &[Vec<u8>],
    min_version: TlsVersion,
) -> anyhow::Result<ClientConfig> {
    let provider = Arc::new(crypto_provider());
    let root_store = build_root_store(&materials.ca_files, &materials.ca_bytes)?;
    let webpki_verifier =
        WebPkiServerVerifier::builder_with_provider(Arc::new(root_store), Arc::clone(&provider))
            .build()?;

    // Unlike the server side, `"*"` cannot short-circuit to the raw webpki
    // verifier: webpki enforces hostname matching, which rejects SPIFFE URI-SAN
    // node certificates. SubjectNameServerVerifier enforces chain validation
    // while allowing CA-only trust when `"*"` is present.
    let verifier: Arc<dyn ServerCertVerifier> = if allowed_subject_names.is_empty() {
        webpki_verifier
    } else {
        Arc::new(SubjectNameServerVerifier {
            inner: webpki_verifier,
            allowed_patterns: allowed_subject_names.to_vec(),
        })
    };

    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(protocol_versions(min_version))?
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

fn build_root_store(ca_files: &[PathBuf], ca_bytes: &[Vec<u8>]) -> anyhow::Result<RootCertStore> {
    let mut root_store = RootCertStore::empty();
    for (path, bytes) in ca_files.iter().zip(ca_bytes) {
        for cert in parse_certs(path, bytes)? {
            root_store.add(cert)?;
        }
    }
    Ok(root_store)
}

/// Parses one or more PEM-encoded certificates from `path`.
pub fn load_certs_from_file(path: &Path) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let bytes = read_file_blocking(path)?;
    parse_certs(path, &bytes)
}

pub(super) fn parse_certs(path: &Path, pem: &[u8]) -> anyhow::Result<Vec<CertificateDer<'static>>> {
    let certs: Vec<_> = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|e| anyhow::anyhow!("Failed to parse certs from '{}': {e}", path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("No certificates found in '{}'", path.display());
    }
    Ok(certs)
}

pub(super) fn parse_private_key(path: &Path, pem: &[u8]) -> anyhow::Result<PrivateKeyDer<'static>> {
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
