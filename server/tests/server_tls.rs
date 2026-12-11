// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! End-to-end tests of the server terminating TLS on all three listeners: ingress
//! (`:8080`), admin (`:9070`) and fabric/control (`:5122`). They start real
//! `restate-server` processes through the local cluster runner and talk to them
//! over TCP, covering the `allow`/`prefer`/`require` modes, the post-quantum key
//! exchange, HTTP/1.1 + HTTP/2, Kubernetes-style live certificate rotation, mTLS
//! subject-name authorization, `/version` advertisement and the `/metrics` scrape.

#![cfg(unix)]
#![allow(clippy::large_futures)]

use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use enumset::EnumSet;
use googletest::IntoTestResult;
use rcgen::{CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SanType};
use reqwest::header::ACCEPT;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, NamedGroup, ProtocolVersion, RootCertStore};
use serde_json::json;
use tracing::info;

use restate_core::network::tls::{
    PROTOCOL_VERSIONS, crypto_provider, install_default_crypto_provider,
};
use restate_local_cluster_runner::node::{BinarySource, NodeSpec, StartedNode};
use restate_types::config::{
    Configuration, FabricTlsOptions, ServerTlsOptions, TlsMode, TlsVersion,
};
use restate_util_time::NonZeroFriendlyDuration;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
const WAIT_INTERVAL: Duration = Duration::from_millis(200);
/// Certificate reload interval of the rotation test.
const ROTATION_REFRESH: Duration = Duration::from_millis(200);
const ROTATION_TIMEOUT: Duration = Duration::from_secs(30);

/// The loopback TCP ports the server's three listeners bind.
#[derive(Clone, Copy, Debug)]
struct Ports {
    ingress: u16,
    admin: u16,
    fabric: u16,
}

impl Ports {
    fn loopback(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }
}

#[derive(Clone, Copy)]
enum HttpVersion {
    H1,
    H2,
}

/// TLS material shared by the test clusters: a CA that signs every server and client
/// certificate, plus the server certificate/key pair the listeners load.
struct TestPki {
    ca_cert: PathBuf,
    server_cert: PathBuf,
    server_key: PathBuf,
}

struct LeafCert {
    cert: rcgen::Certificate,
    key: KeyPair,
    not_after: i64,
}

fn write_pem(path: &Path, contents: &str) -> anyhow::Result<()> {
    std::fs::write(path, contents).with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

fn generate_ca(common_name: &str) -> anyhow::Result<CertifiedIssuer<'static, KeyPair>> {
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    let key = KeyPair::generate()?;
    Ok(CertifiedIssuer::self_signed(params, key)?)
}

fn generate_leaf(
    ca: &CertifiedIssuer<'_, KeyPair>,
    common_name: &str,
    subject_alt_names: &[&str],
    validity_days: u64,
) -> anyhow::Result<LeafCert> {
    // Test listeners bind loopback addresses; the harness dials them both by IP and
    // as `localhost`, so the leaf must cover both. Validity stays within the 398-day
    // cap enforced by macOS Security.framework (used by rustls-platform-verifier).
    let mut params = CertificateParams::new(vec![
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
        "::1".to_owned(),
    ])?;
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    let now = std::time::SystemTime::now();
    params.not_before = (now - Duration::from_secs(3600)).into();
    params.not_after = (now + Duration::from_secs(validity_days * 86_400)).into();
    let not_after = params.not_after.unix_timestamp();
    params.extended_key_usages = vec![
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
    ];
    for san in subject_alt_names {
        params
            .subject_alt_names
            .push(SanType::URI((*san).try_into()?));
    }
    let key = KeyPair::generate()?;
    let cert = params.signed_by(&key, ca)?;
    Ok(LeafCert {
        cert,
        key,
        not_after,
    })
}

impl TestPki {
    fn new(dir: &Path, ca: &CertifiedIssuer<'_, KeyPair>) -> anyhow::Result<Self> {
        let ca_cert = dir.join("ca.pem");
        write_pem(&ca_cert, &ca.pem())?;

        let leaf = generate_leaf(ca, "restate-server", &[], 30)?;
        let server_cert = dir.join("server.pem");
        let server_key = dir.join("server-key.pem");
        write_pem(&server_cert, &leaf.cert.pem())?;
        write_pem(&server_key, &leaf.key.serialize_pem())?;

        Ok(Self {
            ca_cert,
            server_cert,
            server_key,
        })
    }

    fn write_identity(&self, dir: &Path, name: &str, leaf: &LeafCert) -> anyhow::Result<PathBuf> {
        let path = dir.join(format!("{name}.pem"));
        write_pem(&path, &leaf.cert.pem())?;
        write_pem(
            &dir.join(format!("{name}-key.pem")),
            &leaf.key.serialize_pem(),
        )?;
        Ok(path)
    }

    fn key_path(&self, dir: &Path, name: &str) -> PathBuf {
        dir.join(format!("{name}-key.pem"))
    }
}

/// Writes a Kubernetes-style projected secret: the certificate files are stable symlinks
/// through `..data`, which points at the current generation directory. Swapping `..data`
/// atomically (rename over the old symlink) is how a kubelet rolls a secret, and it is
/// what the server's certificate hot-reloader has to follow.
fn write_k8s_bundle(
    dir: &Path,
    generation: &str,
    cert_pem: &str,
    key_pem: &str,
) -> anyhow::Result<()> {
    let generation_dir = dir.join(generation);
    std::fs::create_dir_all(&generation_dir)
        .with_context(|| format!("creating {}", generation_dir.display()))?;
    write_pem(&generation_dir.join("tls.crt"), cert_pem)?;
    write_pem(&generation_dir.join("tls.key"), key_pem)?;

    let staging_link = dir.join("..data_tmp");
    if std::fs::symlink_metadata(&staging_link).is_ok() {
        std::fs::remove_file(&staging_link)?;
    }
    symlink(generation, &staging_link)?;
    std::fs::rename(&staging_link, dir.join("..data"))?;

    for file_name in ["tls.crt", "tls.key"] {
        let link = dir.join(file_name);
        if std::fs::symlink_metadata(&link).is_err() {
            symlink(Path::new("..data").join(file_name), &link)?;
        }
    }
    Ok(())
}

fn base_config() -> Configuration {
    let mut config = Configuration::new_random_ports();
    config.common.default_num_partitions = 1;
    "warn,restate=info".clone_into(&mut config.common.log_filter);
    config
}

fn fabric_tls(
    cert_file: &Path,
    key_file: &Path,
    ca_cert: &Path,
    mode: TlsMode,
    refresh_interval: NonZeroFriendlyDuration,
) -> FabricTlsOptions {
    FabricTlsOptions {
        mode,
        min_version: TlsVersion::default(),
        cert_file: cert_file.to_owned(),
        key_file: key_file.to_owned(),
        ca_files: vec![ca_cert.to_owned()],
        require_client_auth: false,
        refresh_interval,
        allowed_subject_names: Vec::new(),
    }
}

fn inheriting_server_tls(
    mode: TlsMode,
    refresh_interval: Option<NonZeroFriendlyDuration>,
) -> ServerTlsOptions {
    ServerTlsOptions {
        mode,
        refresh_interval,
        ..ServerTlsOptions::default()
    }
}

/// Allocates three distinct loopback TCP ports via the cross-process test port pool,
/// avoiding bind-release-rebind races under parallel `nextest` runs.
fn free_ports() -> anyhow::Result<Ports> {
    let next =
        || Ok::<_, anyhow::Error>(restate_local_cluster_runner::random_socket_address()?.port());
    Ok(Ports {
        ingress: next()?,
        admin: next()?,
        fabric: next()?,
    })
}

fn set_listener_address(section: &mut serde_json::Value, port: u16) -> anyhow::Result<()> {
    let section = section
        .as_object_mut()
        .context("listener section is not a JSON object")?;
    section.insert("listen-mode".to_owned(), json!("tcp"));
    section.insert("bind-ip".to_owned(), json!("127.0.0.1"));
    section.insert("bind-port".to_owned(), json!(port));
    Ok(())
}

fn config_with_ports(config: Configuration, ports: Ports) -> anyhow::Result<Configuration> {
    let mut json = serde_json::to_value(&config)?;
    set_listener_address(&mut json, ports.fabric)?;
    set_listener_address(&mut json["ingress"], ports.ingress)?;
    set_listener_address(&mut json["admin"], ports.admin)?;
    Ok(serde_json::from_value(json)?)
}

/// Starts a single auto-provisioned node with TCP-only listeners on the given ports.
async fn start_single_node(
    cluster_name: &str,
    config: Configuration,
    ports: Ports,
) -> anyhow::Result<StartedNode> {
    let config = config_with_ports(config, ports)?;
    // Kept on disk; `restate_test_util` removes it when the test process exits.
    let base_dir = restate_test_util::tempdir()?.keep();
    let mut nodes =
        NodeSpec::new_test_nodes(config, BinarySource::CargoTest, EnumSet::all(), 1, true);
    let node = nodes.pop().context("a single test node")?;
    let node = node
        .start_clustered(base_dir, cluster_name)
        .await
        .with_context(|| format!("starting cluster {cluster_name}"))?;
    info!(cluster_name, ?ports, "started single-node cluster");
    Ok(node)
}

fn reqwest_client(
    pki: &TestPki,
    identity: Option<(&Path, &Path)>,
    version: HttpVersion,
) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder();
    for certificate in reqwest::Certificate::from_pem_bundle(&std::fs::read(&pki.ca_cert)?)? {
        builder = builder.add_root_certificate(certificate);
    }
    if let Some((cert_file, key_file)) = identity {
        let mut pem = std::fs::read(cert_file)?;
        pem.extend(std::fs::read(key_file)?);
        builder = builder.identity(reqwest::Identity::from_pem(&pem)?);
    }
    builder = match version {
        HttpVersion::H1 => builder.http1_only(),
        HttpVersion::H2 => builder.http2_prior_knowledge(),
    };
    Ok(builder.build()?)
}

fn expected_http_version(version: HttpVersion) -> reqwest::Version {
    match version {
        HttpVersion::H1 => reqwest::Version::HTTP_11,
        HttpVersion::H2 => reqwest::Version::HTTP_2,
    }
}

async fn get_ok(client: &reqwest::Client, url: &str, version: HttpVersion) -> anyhow::Result<()> {
    let response = client
        .get(url)
        .header(ACCEPT, "application/json")
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    anyhow::ensure!(
        response.status().is_success(),
        "GET {url} returned {}",
        response.status()
    );
    anyhow::ensure!(
        response.version() == expected_http_version(version),
        "GET {url} negotiated {:?} instead of {:?}",
        response.version(),
        expected_http_version(version)
    );
    Ok(())
}

/// Like [`get_ok`], but retries until the listener is serving. Used for the first request
/// to a listener, since the roles take over their bound sockets asynchronously.
async fn wait_for_ok(
    client: &reqwest::Client,
    url: &str,
    version: HttpVersion,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        match get_ok(client, url, version).await {
            Ok(()) => return Ok(()),
            Err(err) if tokio::time::Instant::now() >= deadline => return Err(err),
            Err(_) => tokio::time::sleep(WAIT_INTERVAL).await,
        }
    }
}

async fn version_ingress_endpoint(client: &reqwest::Client, url: &str) -> anyhow::Result<String> {
    let response = client
        .get(url)
        .header(ACCEPT, "application/json")
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    anyhow::ensure!(
        response.status().is_success(),
        "GET {url} returned {}",
        response.status()
    );
    let body: serde_json::Value = response.json().await?;
    body["ingress_endpoint"]
        .as_str()
        .map(ToOwned::to_owned)
        .with_context(|| format!("no ingress_endpoint in /version response: {body}"))
}

async fn scrape_metrics(client: &reqwest::Client, fabric_url: &str) -> anyhow::Result<String> {
    let url = format!("{fabric_url}/metrics");
    let response = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    anyhow::ensure!(
        response.status().is_success(),
        "GET {url} returned {}",
        response.status()
    );
    Ok(response.text().await?)
}

/// Value of a Prometheus sample whose series carries every given label.
fn metric_value(metrics: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    metrics.lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        if series != name && !series.starts_with(&format!("{name}{{")) {
            return None;
        }
        if !labels
            .iter()
            .all(|(key, value)| series.contains(&format!("{key}=\"{value}\"")))
        {
            return None;
        }
        value.parse().ok()
    })
}

fn require_metric(metrics: &str, name: &str, labels: &[(&str, &str)]) -> anyhow::Result<f64> {
    metric_value(metrics, name, labels).ok_or_else(|| {
        let related: Vec<_> = metrics
            .lines()
            .filter(|line| line.starts_with(name))
            .collect();
        anyhow::anyhow!(
            "missing metric {name} with labels {labels:?}; related samples: {related:?}"
        )
    })
}

struct ObservedTls {
    version: Option<ProtocolVersion>,
    group: Option<NamedGroup>,
    alpn: Option<Vec<u8>>,
    leaf: Vec<u8>,
}

/// Performs a TLS handshake with Restate's crypto policy and reports what was negotiated.
async fn observe_tls(
    address: SocketAddr,
    ca_cert: PathBuf,
    h2_only_alpn: bool,
) -> anyhow::Result<ObservedTls> {
    tokio::task::spawn_blocking(move || blocking_observe_tls(address, &ca_cert, h2_only_alpn))
        .await?
}

fn blocking_observe_tls(
    address: SocketAddr,
    ca_cert: &Path,
    h2_only_alpn: bool,
) -> anyhow::Result<ObservedTls> {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(ca_cert)?)?;

    let mut config = ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
        .with_protocol_versions(PROTOCOL_VERSIONS)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if h2_only_alpn {
        config.alpn_protocols = vec![b"h2".to_vec()];
    }

    let mut connection =
        ClientConnection::new(Arc::new(config), ServerName::try_from("localhost")?)?;
    let mut stream = std::net::TcpStream::connect(address)
        .with_context(|| format!("connecting to {address}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    connection.complete_io(&mut stream)?;

    let leaf = connection
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .map(|certificate| certificate.as_ref().to_vec())
        .context("server presented no certificate")?;

    Ok(ObservedTls {
        version: connection.protocol_version(),
        group: connection
            .negotiated_key_exchange_group()
            .map(|group| group.name()),
        alpn: connection.alpn_protocol().map(|protocol| protocol.to_vec()),
        leaf,
    })
}

async fn wait_for_leaf(
    port: u16,
    ca_cert: PathBuf,
    expected_leaf: &[u8],
) -> anyhow::Result<ObservedTls> {
    let deadline = tokio::time::Instant::now() + ROTATION_TIMEOUT;
    loop {
        let observed = observe_tls(Ports::loopback(port), ca_cert.clone(), false).await?;
        if observed.leaf == expected_leaf {
            return Ok(observed);
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "listener on {port} did not serve the rotated certificate in time \
             (serving {} bytes, expected {} bytes)",
            observed.leaf.len(),
            expected_leaf.len()
        );
        tokio::time::sleep(WAIT_INTERVAL).await;
    }
}

/// `allow` on all listeners: TLS is terminated, both transports are served, and the node
/// keeps advertising plaintext.
async fn verify_allow_mode(pki: &TestPki) -> anyhow::Result<()> {
    let ports = free_ports()?;
    let mut config = base_config();
    *config.common.fabric_tls_mut() = Some(fabric_tls(
        &pki.server_cert,
        &pki.server_key,
        &pki.ca_cert,
        TlsMode::Allow,
        NonZeroFriendlyDuration::from_secs_unchecked(3600),
    ));
    config.ingress.tls = inheriting_server_tls(TlsMode::Allow, None);
    config.admin.tls = inheriting_server_tls(TlsMode::Allow, None);

    let _node = start_single_node("server_tls_allow", config, ports).await?;

    let listeners = [
        (ports.ingress, "/restate/health"),
        (ports.admin, "/health"),
        (ports.fabric, "/health"),
    ];
    for (port, path) in listeners {
        for scheme in ["http", "https"] {
            for version in [HttpVersion::H1, HttpVersion::H2] {
                let client = reqwest_client(pki, None, version)?;
                let url = format!("{scheme}://127.0.0.1:{port}{path}");
                wait_for_ok(&client, &url, version).await?;
            }
        }
    }

    // The ingress and admin listeners must negotiate TLS 1.3 with the post-quantum hybrid
    // key exchange and `h2` over ALPN.
    for port in [ports.ingress, ports.admin] {
        let observed = observe_tls(Ports::loopback(port), pki.ca_cert.clone(), true).await?;
        assert_eq!(
            observed.version,
            Some(ProtocolVersion::TLSv1_3),
            "listener on {port} must negotiate TLS 1.3"
        );
        assert_eq!(
            observed.group,
            Some(NamedGroup::X25519MLKEM768),
            "listener on {port} must negotiate the post-quantum hybrid key exchange"
        );
        assert_eq!(
            observed.alpn.as_deref(),
            Some(b"h2".as_slice()),
            "listener on {port} must negotiate the h2 ALPN protocol"
        );
    }

    // `allow` still advertises plaintext, so existing plaintext clients are unaffected.
    let endpoint = version_ingress_endpoint(
        &reqwest_client(pki, None, HttpVersion::H2)?,
        &format!("https://127.0.0.1:{}/version", ports.admin),
    )
    .await?;
    assert_eq!(
        endpoint,
        format!("http://127.0.0.1:{}/", ports.ingress),
        "allow mode must advertise the plaintext ingress endpoint"
    );

    // The metrics are served by the fabric listener; scrape them over TLS. The requests
    // above must be reflected in the certificate and connection metrics.
    let metrics = scrape_metrics(
        &reqwest_client(pki, None, HttpVersion::H1)?,
        &format!("https://127.0.0.1:{}", ports.fabric),
    )
    .await?;

    for listener in ["ingress", "admin"] {
        require_metric(
            &metrics,
            "restate_tls_cert_expiry_seconds",
            &[("listener", listener)],
        )?;
        require_metric(
            &metrics,
            "restate_tls_cert_last_reload_seconds",
            &[("listener", listener)],
        )?;
        require_metric(
            &metrics,
            "restate_tls_connections_total",
            &[("listener", listener), ("transport", "tls")],
        )?;
        require_metric(
            &metrics,
            "restate_tls_connections_total",
            &[("listener", listener), ("transport", "plaintext")],
        )?;
    }
    let handshakes = require_metric(
        &metrics,
        "restate_tls_handshakes_total",
        &[("listener", "ingress"), ("kx_group", "X25519MLKEM768")],
    )?;
    assert!(
        handshakes >= 1.0,
        "the post-quantum handshake must be counted, got {handshakes}"
    );

    Ok(())
}

/// `prefer` on ingress and admin: TLS is advertised, both transports are still served,
/// and `/version` advertises the `https://` ingress endpoint.
async fn verify_prefer_mode(pki: &TestPki) -> anyhow::Result<()> {
    let ports = free_ports()?;
    let mut config = base_config();
    *config.common.fabric_tls_mut() = Some(fabric_tls(
        &pki.server_cert,
        &pki.server_key,
        &pki.ca_cert,
        TlsMode::Allow,
        NonZeroFriendlyDuration::from_secs_unchecked(3600),
    ));
    config.ingress.tls = inheriting_server_tls(TlsMode::Prefer, None);
    config.admin.tls = inheriting_server_tls(TlsMode::Prefer, None);

    let _node = start_single_node("server_tls_prefer", config, ports).await?;

    let listeners = [(ports.ingress, "/restate/health"), (ports.admin, "/health")];
    for (port, path) in listeners {
        for version in [HttpVersion::H1, HttpVersion::H2] {
            let client = reqwest_client(pki, None, version)?;
            let url = format!("https://127.0.0.1:{port}{path}");
            wait_for_ok(&client, &url, version).await?;
        }
        // `prefer` accepts plaintext too, for clients that have not moved yet.
        let client = reqwest_client(pki, None, HttpVersion::H1)?;
        get_ok(
            &client,
            &format!("http://127.0.0.1:{port}{path}"),
            HttpVersion::H1,
        )
        .await?;
    }

    let endpoint = version_ingress_endpoint(
        &reqwest_client(pki, None, HttpVersion::H2)?,
        &format!("https://127.0.0.1:{}/version", ports.admin),
    )
    .await?;
    assert_eq!(
        endpoint,
        format!("https://127.0.0.1:{}/", ports.ingress),
        "prefer mode must advertise the TLS ingress endpoint"
    );

    Ok(())
}

/// `require` on all three listeners, serving a Kubernetes-style projected secret that is
/// rotated while the node runs.
async fn verify_require_mode_with_rotation(
    pki: &TestPki,
    ca: &CertifiedIssuer<'_, KeyPair>,
    work_dir: &Path,
) -> anyhow::Result<()> {
    let ports = free_ports()?;
    let bundle_dir = work_dir.join("k8s-secret");
    let cert_a = generate_leaf(ca, "restate-server-a", &[], 30)?;
    write_k8s_bundle(
        &bundle_dir,
        "..2035_01_01",
        &cert_a.cert.pem(),
        &cert_a.key.serialize_pem(),
    )?;

    let cert_file = bundle_dir.join("tls.crt");
    let key_file = bundle_dir.join("tls.key");
    let refresh =
        NonZeroFriendlyDuration::from_millis_unchecked(ROTATION_REFRESH.as_millis() as u64);

    let mut config = base_config();
    let mut fabric = fabric_tls(
        &cert_file,
        &key_file,
        &pki.ca_cert,
        TlsMode::Require,
        refresh,
    );
    // Require TLS 1.3 via `[tls]` (inherited by admin), while ingress explicitly allows TLS 1.2.
    fabric.min_version = TlsVersion::V1_3;
    *config.common.fabric_tls_mut() = Some(fabric);
    let mut ingress_tls = inheriting_server_tls(TlsMode::Require, Some(refresh));
    ingress_tls.min_version = Some(TlsVersion::V1_2);
    config.ingress.tls = ingress_tls;
    config.admin.tls = inheriting_server_tls(TlsMode::Require, Some(refresh));

    let _node = start_single_node("server_tls_require", config, ports).await?;

    // TLS with HTTP/1.1 and HTTP/2 on the ingress and admin listeners.
    for (port, path) in [(ports.ingress, "/restate/health"), (ports.admin, "/health")] {
        for version in [HttpVersion::H1, HttpVersion::H2] {
            let client = reqwest_client(pki, None, version)?;
            let url = format!("https://127.0.0.1:{port}{path}");
            wait_for_ok(&client, &url, version).await?;
        }
    }

    let endpoint = version_ingress_endpoint(
        &reqwest_client(pki, None, HttpVersion::H2)?,
        &format!("https://127.0.0.1:{}/version", ports.admin),
    )
    .await?;
    assert_eq!(
        endpoint,
        format!("https://127.0.0.1:{}/", ports.ingress),
        "require mode must advertise the TLS ingress endpoint"
    );

    // Plaintext must be rejected on all three listeners.
    for (port, path) in [
        (ports.ingress, "/restate/health"),
        (ports.admin, "/health"),
        (ports.fabric, "/health"),
    ] {
        let client = reqwest_client(pki, None, HttpVersion::H1)?;
        let url = format!("http://127.0.0.1:{port}{path}");
        assert!(
            client.get(&url).send().await.is_err(),
            "require mode must reject plaintext on {url}"
        );
    }

    // Verify `min-version` enforcement: admin inherited `1.3` from `[tls]` and must reject a
    // TLS 1.2-only client, while ingress overrode `min-version = "1.2"` and must accept it.
    let tls12_probe = |port: u16, ca_cert: PathBuf| async move {
        tokio::task::spawn_blocking(move || -> anyhow::Result<Option<ProtocolVersion>> {
            let mut roots = RootCertStore::empty();
            roots.add(CertificateDer::from_pem_file(&ca_cert)?)?;
            let config = ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
                .with_protocol_versions(&[&rustls::version::TLS12])?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let mut conn =
                ClientConnection::new(Arc::new(config), ServerName::try_from("localhost")?)?;
            let mut stream = std::net::TcpStream::connect(Ports::loopback(port))?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
            conn.complete_io(&mut stream)?;
            Ok(conn.protocol_version())
        })
        .await?
    };
    assert_eq!(
        tls12_probe(ports.ingress, pki.ca_cert.clone()).await?,
        Some(ProtocolVersion::TLSv1_2),
        "ingress with min-version = 1.2 must accept TLS 1.2 clients"
    );
    assert!(
        tls12_probe(ports.admin, pki.ca_cert.clone()).await.is_err(),
        "admin inheriting min-version = 1.3 must reject TLS 1.2 clients"
    );

    // The pod is serving generation A; observe it on the ingress and admin listeners.
    let leaf_a = cert_a.cert.der().as_ref().to_vec();
    for port in [ports.ingress, ports.admin] {
        let observed = observe_tls(Ports::loopback(port), pki.ca_cert.clone(), false).await?;
        assert_eq!(
            observed.leaf, leaf_a,
            "listener on {port} must serve certificate generation A before rotation"
        );
    }

    // Roll the secret the way a kubelet does, without restarting the node.
    let cert_b = generate_leaf(ca, "restate-server-b", &[], 90)?;
    write_k8s_bundle(
        &bundle_dir,
        "..2040_01_01",
        &cert_b.cert.pem(),
        &cert_b.key.serialize_pem(),
    )?;

    let leaf_b = cert_b.cert.der().as_ref().to_vec();
    for port in [ports.ingress, ports.admin] {
        wait_for_leaf(port, pki.ca_cert.clone(), &leaf_b).await?;
    }

    // The rotation is also visible in the certificate expiry metric: poll the scrape until
    // the ingress listener reports the new leaf's `not_after`.
    let expected_expiry = cert_b.not_after as f64;
    let deadline = tokio::time::Instant::now() + ROTATION_TIMEOUT;
    let metrics = loop {
        let metrics = scrape_metrics(
            &reqwest_client(pki, None, HttpVersion::H1)?,
            &format!("https://127.0.0.1:{}", ports.fabric),
        )
        .await?;
        let expiry = metric_value(
            &metrics,
            "restate_tls_cert_expiry_seconds",
            &[("listener", "ingress")],
        );
        if expiry == Some(expected_expiry) {
            break metrics;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "the certificate expiry metric did not follow the rotation, last saw {expiry:?}"
        );
        tokio::time::sleep(WAIT_INTERVAL).await;
    };

    require_metric(
        &metrics,
        "restate_tls_cert_expiry_seconds",
        &[("listener", "admin")],
    )?;
    require_metric(
        &metrics,
        "restate_tls_connections_total",
        &[("listener", "ingress"), ("transport", "tls")],
    )?;
    require_metric(
        &metrics,
        "restate_tls_connections_active",
        &[("listener", "fabric"), ("transport", "tls")],
    )?;

    Ok(())
}

#[test_log::test(restate_core::test)]
async fn server_tls_modes_pqc_metrics_and_rotation() -> googletest::Result<()> {
    install_default_crypto_provider();

    let work_dir = restate_test_util::tempdir().unwrap();
    let ca = generate_ca("restate-server-tls-ca").into_test_result()?;
    let pki = TestPki::new(work_dir.path(), &ca).into_test_result()?;

    Box::pin(verify_allow_mode(&pki)).await.into_test_result()?;
    Box::pin(verify_prefer_mode(&pki))
        .await
        .into_test_result()?;
    Box::pin(verify_require_mode_with_rotation(
        &pki,
        &ca,
        work_dir.path(),
    ))
    .await
    .into_test_result()?;

    Ok(())
}

/// Client certificate/key pairs of the mTLS test: one authorized on the ingress listener,
/// one authorized on the admin listener, and one with an ingress-looking SPIFFE subject
/// signed by a CA the server does not trust.
struct ClientIdentities {
    ingress: (PathBuf, PathBuf),
    admin: (PathBuf, PathBuf),
    untrusted: (PathBuf, PathBuf),
}

fn mtls_client_identities(
    dir: &Path,
    pki: &TestPki,
    ca: &CertifiedIssuer<'_, KeyPair>,
    untrusted_ca: &CertifiedIssuer<'_, KeyPair>,
) -> anyhow::Result<ClientIdentities> {
    let write = |ca, name: &str, spiffe_id: &str| -> anyhow::Result<(PathBuf, PathBuf)> {
        let leaf = generate_leaf(ca, name, &[spiffe_id], 30)?;
        let cert = pki.write_identity(dir, name, &leaf)?;
        Ok((cert, pki.key_path(dir, name)))
    };

    Ok(ClientIdentities {
        ingress: write(ca, "ingress-client", "spiffe://restate.cloud/ingress/pod-1")?,
        admin: write(ca, "admin-client", "spiffe://restate.cloud/admin/ops")?,
        untrusted: write(
            untrusted_ca,
            "untrusted-client",
            "spiffe://restate.cloud/ingress/pod-9",
        )?,
    })
}

#[test_log::test(restate_core::test)]
async fn server_tls_mtls_subject_authorization() -> googletest::Result<()> {
    install_default_crypto_provider();

    let work_dir = restate_test_util::tempdir().unwrap();
    let dir = work_dir.path();
    let ca = generate_ca("restate-server-mtls-ca").into_test_result()?;
    let untrusted_ca = generate_ca("restate-server-untrusted-ca").into_test_result()?;
    let pki = TestPki::new(dir, &ca).into_test_result()?;

    let clients = mtls_client_identities(dir, &pki, &ca, &untrusted_ca).into_test_result()?;

    let mut config = base_config();
    config.ingress.tls = ServerTlsOptions {
        mode: TlsMode::Require,
        min_version: None,
        cert_file: Some(pki.server_cert.clone()),
        key_file: Some(pki.server_key.clone()),
        ca_files: vec![pki.ca_cert.clone()],
        require_client_auth: true,
        refresh_interval: None,
        allowed_subject_names: vec!["spiffe://restate.cloud/ingress/*".to_owned()],
    };
    config.admin.tls = ServerTlsOptions {
        mode: TlsMode::Require,
        min_version: None,
        cert_file: Some(pki.server_cert.clone()),
        key_file: Some(pki.server_key.clone()),
        ca_files: vec![pki.ca_cert.clone()],
        require_client_auth: true,
        refresh_interval: None,
        allowed_subject_names: vec!["spiffe://restate.cloud/admin/*".to_owned()],
    };

    let ports = free_ports().into_test_result()?;
    let _node = start_single_node("server_tls_mtls", config, ports)
        .await
        .into_test_result()?;

    let ingress_health = format!("https://127.0.0.1:{}/restate/health", ports.ingress);
    let admin_health = format!("https://127.0.0.1:{}/health", ports.admin);

    // The ingress client is authorized by the ingress listener and rejected by the admin
    // listener, which only allows the admin subject names.
    let ingress = reqwest_client(
        &pki,
        Some((&clients.ingress.0, &clients.ingress.1)),
        HttpVersion::H2,
    )
    .into_test_result()?;
    wait_for_ok(&ingress, &ingress_health, HttpVersion::H2)
        .await
        .into_test_result()?;
    assert!(
        ingress.get(&admin_health).send().await.is_err(),
        "the ingress client must be rejected by the admin listener"
    );

    // ...and the other way around.
    let admin = reqwest_client(
        &pki,
        Some((&clients.admin.0, &clients.admin.1)),
        HttpVersion::H2,
    )
    .into_test_result()?;
    wait_for_ok(&admin, &admin_health, HttpVersion::H2)
        .await
        .into_test_result()?;
    assert!(
        admin.get(&ingress_health).send().await.is_err(),
        "the admin client must be rejected by the ingress listener"
    );

    // A client without a certificate cannot authenticate at all.
    let anonymous = reqwest_client(&pki, None, HttpVersion::H2).into_test_result()?;
    assert!(
        anonymous.get(&ingress_health).send().await.is_err(),
        "the ingress listener must reject clients without a certificate"
    );
    assert!(
        anonymous.get(&admin_health).send().await.is_err(),
        "the admin listener must reject clients without a certificate"
    );

    // A matching SPIFFE subject signed by an untrusted CA is not enough.
    let untrusted = reqwest_client(
        &pki,
        Some((&clients.untrusted.0, &clients.untrusted.1)),
        HttpVersion::H2,
    )
    .into_test_result()?;
    assert!(
        untrusted.get(&ingress_health).send().await.is_err(),
        "the ingress listener must reject certificates from an untrusted CA"
    );
    assert!(
        untrusted.get(&admin_health).send().await.is_err(),
        "the admin listener must reject certificates from an untrusted CA"
    );

    Ok(())
}
