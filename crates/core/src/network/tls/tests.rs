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
use std::time::Duration;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;

use restate_types::config::{FabricTlsOptions, TlsMode};
use restate_util_time::NonZeroFriendlyDuration;

use super::materials::{parse_certs, parse_private_key};
use super::*;

struct TestCa {
    issuer: rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
    pem: String,
}

impl TestCa {
    fn new(name: &str) -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = rcgen::KeyPair::generate().unwrap();
        let issuer = rcgen::CertifiedIssuer::self_signed(params, key).unwrap();
        let pem = issuer.pem();
        Self { issuer, pem }
    }

    fn sign_leaf(&self, dns_name: &str, expired: bool) -> (String, String, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(vec![dns_name.to_owned()]).unwrap();
        if expired {
            params.not_before = rcgen::date_time_ymd(2020, 1, 1);
            params.not_after = rcgen::date_time_ymd(2021, 1, 1);
        }
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        (cert.pem(), key.serialize_pem(), cert.der().to_vec())
    }
}

struct TestDir {
    _guard: tempfile::TempDir,
    dir: PathBuf,
}

impl TestDir {
    fn new() -> Self {
        let guard = restate_test_util::tempdir().unwrap();
        let dir = guard.path().to_path_buf();
        Self { _guard: guard, dir }
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.dir.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }
}

fn spec_for(
    cert: &Path,
    key: &Path,
    cas: Vec<PathBuf>,
    require_client_auth: bool,
    allowed_subject_names: Vec<String>,
) -> ServerTlsSpec {
    ServerTlsSpec {
        listener: "test",
        cert_file: cert.to_path_buf(),
        key_file: key.to_path_buf(),
        ca_files: cas,
        require_client_auth,
        allowed_subject_names,
        refresh_interval: Duration::from_secs(60),
        alpn_protocols: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        min_version: restate_types::config::TlsVersion::default(),
    }
}

fn client_trusting(ca_pem: &str) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    for cert in parse_certs(Path::new("ca.pem"), ca_pem.as_bytes()).unwrap() {
        roots.add(cert).unwrap();
    }
    ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
        .with_protocol_versions(PROTOCOL_VERSIONS)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

async fn connect_and_peer_cert_der(
    addr: std::net::SocketAddr,
    client_cfg: ClientConfig,
) -> anyhow::Result<Vec<u8>> {
    let connector = TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(addr).await?;
    let mut tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await?;
    let der = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certs| certs.first())
        .map(|c| c.as_ref().to_vec())
        .ok_or_else(|| anyhow::anyhow!("server sent no certificate"))?;
    tls.write_all(b"hi").await?;
    let mut reply = [0u8; 2];
    tls.read_exact(&mut reply).await?;
    Ok(der)
}

async fn spawn_echo_server(
    acceptor: TcpTlsAcceptor,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(Some(mut stream)) = acceptor.accept(tcp, std::future::pending()).await {
                    let mut buf = [0u8; 2];
                    if stream.read_exact(&mut buf).await.is_ok() {
                        let _ = stream.write_all(&buf).await;
                    }
                }
            });
        }
    });
    (addr, handle)
}

#[test]
fn startup_validation_and_error_sanitization() {
    let dir = TestDir::new();
    let ca = TestCa::new("ca");
    let (cert_pem, key_pem, _) = ca.sign_leaf("localhost", false);
    let (_, wrong_key_pem, _) = ca.sign_leaf("localhost", false);
    let (expired_pem, expired_key_pem, _) = ca.sign_leaf("localhost", true);

    let cert = dir.write("cert.pem", &cert_pem);
    let key = dir.write("key.pem", &key_pem);
    let wrong_key = dir.write("wrong.pem", &wrong_key_pem);
    let garbage = dir.write("garbage.pem", "not pem at all\n");
    let expired_cert = dir.write("expired.pem", &expired_pem);
    let expired_key = dir.write("expired.key", &expired_key_pem);

    // Valid server-only config ignores unused/nonexistent CA paths.
    let spec = spec_for(
        &cert,
        &key,
        vec![dir.dir.join("unused-missing-ca.pem")],
        false,
        Vec::new(),
    );
    TlsServerConfig::from_spec(spec).expect("valid materials must load");

    // Client auth with empty allowed_subject_names must fail closed.
    let ca_file = dir.write("ca.pem", &ca.pem);
    let fail_open = spec_for(&cert, &key, vec![ca_file], true, Vec::new());
    assert!(TlsServerConfig::from_spec(fail_open).is_err());

    // Mismatched cert/key pair is rejected.
    let mismatched = spec_for(&cert, &wrong_key, Vec::new(), false, Vec::new());
    let Err(err) = TlsServerConfig::from_spec(mismatched) else {
        panic!("mismatched cert/key must fail");
    };
    assert!(err.to_string().contains("not a valid pair"));

    // Corrupt key is rejected without leaking raw key bytes.
    let secret = "SUPER_SECRET_PRIVATE_KEY_PAYLOAD_DO_NOT_LOG";
    let leaked_line = format!("-----BEGIN PRIVATE KEY-----{secret}");
    let err = parse_private_key(Path::new("key.pem"), leaked_line.as_bytes()).unwrap_err();
    assert!(!err.to_string().contains(secret));
    assert!(
        TlsServerConfig::from_spec(spec_for(&cert, &garbage, Vec::new(), false, Vec::new()))
            .is_err()
    );

    // Expired cert loads (warns) so operators can renew without an outage.
    let (_, reloader) = TlsServerConfig::from_spec(spec_for(
        &expired_cert,
        &expired_key,
        Vec::new(),
        false,
        Vec::new(),
    ))
    .expect("expired cert must still load");
    assert!(reloader.not_after() < now_unix_secs());
}

#[tokio::test]
async fn reloader_rotates_via_symlink_and_preserves_previous_config_on_error() {
    let dir = TestDir::new();
    let ca = TestCa::new("ca");
    let (cert_a, key_a, der_a) = ca.sign_leaf("localhost", false);
    let (cert_b, key_b, der_b) = ca.sign_leaf("localhost", false);

    // Simulate Kubernetes projected secret layout:
    // cert.pem -> ..data/cert.pem, ..data -> ..gen_a (later atomically swapped to ..gen_b)
    let gen_a = dir.dir.join("..gen_a");
    let gen_b = dir.dir.join("..gen_b");
    std::fs::create_dir_all(&gen_a).unwrap();
    std::fs::create_dir_all(&gen_b).unwrap();
    std::fs::write(gen_a.join("cert.pem"), &cert_a).unwrap();
    std::fs::write(gen_a.join("key.pem"), &key_a).unwrap();
    std::fs::write(gen_b.join("cert.pem"), &cert_b).unwrap();
    std::fs::write(gen_b.join("key.pem"), &key_b).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(&gen_a, dir.dir.join("..data")).unwrap();
        symlink("..data/cert.pem", dir.dir.join("cert.pem")).unwrap();
        symlink("..data/key.pem", dir.dir.join("key.pem")).unwrap();
    }
    #[cfg(not(unix))]
    {
        std::fs::write(dir.dir.join("cert.pem"), &cert_a).unwrap();
        std::fs::write(dir.dir.join("key.pem"), &key_a).unwrap();
    }

    let spec = spec_for(
        &dir.dir.join("cert.pem"),
        &dir.dir.join("key.pem"),
        Vec::new(),
        false,
        Vec::new(),
    );
    let (server, mut reloader) = TlsServerConfig::from_spec(spec).unwrap();
    let acceptor = TcpTlsAcceptor::new(server, TlsEnforcement::Required);
    let (addr, server_task) = spawn_echo_server(acceptor).await;

    // Initial handshake serves cert A; unchanged reload is a no-op.
    assert_eq!(
        connect_and_peer_cert_der(addr, client_trusting(&ca.pem))
            .await
            .unwrap(),
        der_a
    );
    assert!(!reloader.reload_once().await.unwrap());

    // Atomic symlink swap to gen_b -> reload installs cert B.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let tmp = dir.dir.join("..data_tmp");
        symlink(&gen_b, &tmp).unwrap();
        std::fs::rename(&tmp, dir.dir.join("..data")).unwrap();
    }
    #[cfg(not(unix))]
    {
        std::fs::write(dir.dir.join("cert.pem"), &cert_b).unwrap();
        std::fs::write(dir.dir.join("key.pem"), &key_b).unwrap();
    }
    assert!(reloader.reload_once().await.unwrap());
    assert_eq!(
        connect_and_peer_cert_der(addr, client_trusting(&ca.pem))
            .await
            .unwrap(),
        der_b
    );

    // Corrupting the key on disk makes reload fail while continuing to serve cert B.
    std::fs::write(gen_b.join("key.pem"), "corrupt key\n").unwrap();
    assert!(reloader.reload_once().await.is_err());
    assert_eq!(
        connect_and_peer_cert_der(addr, client_trusting(&ca.pem))
            .await
            .unwrap(),
        der_b
    );

    server_task.abort();
}

#[tokio::test]
async fn fabric_reloader_rotates_server_and_client_together() {
    let dir = TestDir::new();
    let old_ca = TestCa::new("old-ca");
    let new_ca = TestCa::new("new-ca");
    let (old_cert, old_key, _) = old_ca.sign_leaf("localhost", false);
    let (new_cert, new_key, new_der) = new_ca.sign_leaf("localhost", false);

    let cert_path = dir.write("cert.pem", &old_cert);
    let key_path = dir.write("key.pem", &old_key);
    let ca_path = dir.write("ca.pem", &old_ca.pem);

    let opts = FabricTlsOptions {
        mode: TlsMode::Require,
        min_version: restate_types::config::TlsVersion::default(),
        cert_file: cert_path.clone(),
        key_file: key_path.clone(),
        ca_files: vec![ca_path.clone()],
        require_client_auth: true,
        refresh_interval: NonZeroFriendlyDuration::from_secs_unchecked(60),
        allowed_subject_names: vec!["*".to_owned()],
    };
    let (server, client, mut reloader) = TlsServerConfig::new_fabric_pair(&opts).unwrap();
    let acceptor = TcpTlsAcceptor::new(server, TlsEnforcement::Required);
    let (addr, server_task) = spawn_echo_server(acceptor).await;

    // Fresh fabric client connects to fabric server under old_ca.
    let tcp = TcpStream::connect(addr).await.unwrap();
    let _ = client
        .tls_connector()
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("initial mTLS handshake must succeed");

    // Rotate cert, key, and CA atomically onto new_ca.
    std::fs::write(&cert_path, &new_cert).unwrap();
    std::fs::write(&key_path, &new_key).unwrap();
    std::fs::write(&ca_path, &new_ca.pem).unwrap();
    assert!(reloader.reload_once().await.unwrap());

    // Rotated fabric client connects to rotated fabric server and sees new_der.
    let tcp = TcpStream::connect(addr).await.unwrap();
    let conn = client
        .tls_connector()
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("rotated mTLS handshake must succeed");
    assert_eq!(
        conn.get_ref().1.peer_certificates().unwrap()[0].as_ref(),
        new_der.as_slice()
    );

    // A stale client trusting new_ca for server auth but presenting an old_ca
    // client cert is rejected by the rotated server's client verifier.
    let mut new_roots = RootCertStore::empty();
    for c in parse_certs(Path::new("new_ca.pem"), new_ca.pem.as_bytes()).unwrap() {
        new_roots.add(c).unwrap();
    }
    let old_certs = parse_certs(Path::new("old_cert.pem"), old_cert.as_bytes()).unwrap();
    let old_priv = parse_private_key(Path::new("old_key.pem"), old_key.as_bytes()).unwrap();
    let stale_client = ClientConfig::builder_with_provider(Arc::new(crypto_provider()))
        .with_protocol_versions(PROTOCOL_VERSIONS)
        .unwrap()
        .with_root_certificates(new_roots)
        .with_client_auth_cert(old_certs, old_priv)
        .unwrap();
    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(Arc::new(stale_client));
    let mut stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    // TLS 1.3 delivers client-cert rejection post-handshake on the first read.
    let _ = stream.write_all(b"hi").await;
    let mut buf = [0u8; 2];
    assert!(stream.read_exact(&mut buf).await.is_err());

    server_task.abort();
}

mod prop_tests {
    use proptest::prelude::*;

    use super::*;

    const HEADERS: &[&str] = &[
        "-----BEGIN PRIVATE KEY-----",
        "-----BEGIN EC PRIVATE KEY-----",
        "-----BEGIN RSA PRIVATE KEY-----",
        "-----BEGIN ",
        "",
    ];
    const FOOTERS: &[&str] = &[
        "-----END PRIVATE KEY-----",
        "-----END EC PRIVATE KEY-----",
        "-----END ",
        "",
    ];

    fn secret_token() -> impl Strategy<Value = String> {
        proptest::collection::vec(
            proptest::sample::select(
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/" as &[u8],
            ),
            16..=32,
        )
        .prop_map(|bytes| String::from_utf8(bytes).unwrap())
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        /// Malformed PEM inputs embedding secret key bytes must never echo those
        /// bytes into the formatted `Display` or `Debug` error.
        #[test]
        fn parse_private_key_never_leaks_key_bytes_in_errors(
            prefix in proptest::collection::vec(any::<u8>(), 0..32),
            header in proptest::sample::select(HEADERS),
            sep1 in proptest::sample::select(&["", "\n", "\r\n", " ", "\\n"][..]),
            secret in secret_token(),
            sep2 in proptest::sample::select(&["", "\n", " ", "\\n"][..]),
            footer in proptest::sample::select(FOOTERS),
            suffix in proptest::collection::vec(any::<u8>(), 0..32),
        ) {
            let mut pem = Vec::new();
            pem.extend_from_slice(&prefix);
            pem.extend_from_slice(header.as_bytes());
            pem.extend_from_slice(sep1.as_bytes());
            pem.extend_from_slice(secret.as_bytes());
            pem.extend_from_slice(sep2.as_bytes());
            pem.extend_from_slice(footer.as_bytes());
            pem.extend_from_slice(&suffix);

            let err = parse_private_key(Path::new("/etc/restate/tls/key.pem"), &pem)
                .expect_err("synthetic malformed PEM must not parse as a valid private key");
            let display = format!("{err}");
            let debug = format!("{err:?}");
            prop_assert!(!display.contains(&secret), "Display leaked secret: {}", display);
            prop_assert!(!debug.contains(&secret), "Debug leaked secret: {}", debug);
        }

        /// Arbitrary bytes must never panic in either PEM parser.
        #[test]
        fn pem_parsers_never_panic_on_arbitrary_bytes(
            bytes in proptest::collection::vec(any::<u8>(), 0..512),
        ) {
            let _ = parse_private_key(Path::new("key.pem"), &bytes);
            let _ = parse_certs(Path::new("cert.pem"), &bytes);
        }
    }
}
