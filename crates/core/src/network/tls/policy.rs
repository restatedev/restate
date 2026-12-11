// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use rustls::SupportedCipherSuite;
use rustls::crypto::aws_lc_rs::{cipher_suite, kx_group};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};

use restate_types::config::TlsVersion;

/// Protocol versions offered by Restate's default TLS crypto policy (TLS 1.3 + TLS 1.2).
pub const PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];

/// Protocol versions offered when `min-version = "1.3"` is configured.
const TLS13_ONLY_VERSIONS: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS13];

/// Returns the rustls protocol version slice permitted by `min_version`.
pub const fn protocol_versions(
    min_version: TlsVersion,
) -> &'static [&'static rustls::SupportedProtocolVersion] {
    match min_version {
        TlsVersion::V1_2 => PROTOCOL_VERSIONS,
        TlsVersion::V1_3 => TLS13_ONLY_VERSIONS,
    }
}

/// Key exchange groups offered by Restate's TLS crypto policy, post-quantum first.
///
/// Hybrid ML-KEM groups come first for post-quantum security with classical
/// fallback, followed by pure `MLKEM1024` (FIPS 203 / CNSA 2.0 alignment with
/// Restate Cloud's `crypto_policy`), then classical ECDHE groups.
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

/// Authoritative TLS crypto policy for Restate: [`PROTOCOL_VERSIONS`] combined
/// with post-quantum-first key exchange groups and forward-secret AEAD cipher
/// suites. All TLS configurations must be built from this provider.
pub fn crypto_provider() -> CryptoProvider {
    CryptoProvider {
        kx_groups: KX_GROUPS.to_vec(),
        cipher_suites: CIPHER_SUITES.to_vec(),
        ..rustls::crypto::aws_lc_rs::default_provider()
    }
}

/// Installs [`crypto_provider()`] as the process-wide rustls default provider if
/// none is installed yet, then verifies that the installed provider matches this
/// module's policy.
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::crypto::CryptoProvider;
    use rustls::crypto::aws_lc_rs::kx_group;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
    use rustls::{
        ClientConfig, ClientConnection, ConnectionCommon, NamedGroup, ProtocolVersion,
        RootCertStore, ServerConfig, ServerConnection,
    };

    use super::*;

    struct TestPki {
        cert: CertificateDer<'static>,
        key: PrivateKeyDer<'static>,
        roots: Arc<RootCertStore>,
    }

    fn test_pki() -> TestPki {
        let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        TestPki {
            cert: cert.der().clone(),
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_pair.serialize_der())),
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

    #[test]
    fn tls13_min_version_rejects_tls12_clients_and_accepts_tls13() {
        let pki = test_pki();
        let tls13_server = ServerConfig::builder_with_provider(Arc::new(crypto_provider()))
            .with_protocol_versions(protocol_versions(TlsVersion::V1_3))
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![pki.cert.clone()], pki.key.clone_key())
            .unwrap();

        let tls13_client = client_config_with(
            crypto_provider(),
            protocol_versions(TlsVersion::V1_3),
            Arc::clone(&pki.roots),
        );
        let (client, server) = policy_handshake(tls13_client, tls13_server.clone());
        assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        assert_eq!(server.protocol_version(), Some(ProtocolVersion::TLSv1_3));

        // A TLS 1.2-only client must be rejected by the TLS 1.3-only server.
        let tls12_client = client_config_with(
            x25519_only_provider(),
            &[&rustls::version::TLS12],
            Arc::clone(&pki.roots),
        );
        let mut client = ClientConnection::new(
            Arc::new(tls12_client),
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = ServerConnection::new(Arc::new(tls13_server)).unwrap();
        let failed = (0..8).any(|_| {
            transfer(&mut client, &mut server).is_err()
                || transfer(&mut server, &mut client).is_err()
        });
        assert!(
            failed,
            "TLS 1.2 client must be rejected when min-version is 1.3"
        );
    }
}
