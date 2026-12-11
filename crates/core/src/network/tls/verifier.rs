// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};
use wildmatch::WildMatchPattern;
use x509_parser::prelude::*;

/// Returns true if the certificate's Subject Common Name (CN) or any DNS/URI
/// Subject Alternative Name matches at least one allowed `*`-glob pattern.
pub(super) fn cert_subject_matches(
    cert_der: &CertificateDer<'_>,
    allowed_patterns: &[String],
) -> bool {
    let Ok((_, cert)) = X509Certificate::from_der(cert_der.as_ref()) else {
        return false;
    };

    if let Some(cn) = cert.subject().iter_common_name().next()
        && let Ok(cn_str) = cn.as_str()
        && allowed_patterns.iter().any(|p| glob_match(p, cn_str))
    {
        return true;
    }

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

    san.general_names.iter().any(|name| {
        let value = match name {
            GeneralName::DNSName(dns) => *dns,
            GeneralName::URI(uri) => *uri,
            _ => return false,
        };
        allowed_patterns.iter().any(|p| glob_match(p, value))
    })
}

/// `*`-only glob matcher; `?` is disabled so it matches literally in URIs/DNS names.
pub(super) fn glob_match(pattern: &str, value: &str) -> bool {
    // `wildmatch` requires a distinct single-char wildcard; passing `\0` would
    // let a literal `\0` in `pattern` match any single character unless rejected.
    if pattern.contains('\0') {
        return false;
    }
    WildMatchPattern::<'*', '\0'>::new(pattern).matches(value)
}

/// Wraps a standard client certificate verifier with subject-name authorization.
#[derive(Debug)]
pub(super) struct SubjectNameClientVerifier {
    pub(super) inner: Arc<dyn ClientCertVerifier>,
    pub(super) allowed_patterns: Vec<String>,
}

impl ClientCertVerifier for SubjectNameClientVerifier {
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

        if !cert_subject_matches(end_entity, &self.allowed_patterns) {
            // Maps to an AccessDenied alert: chain is valid, identity is unauthorized.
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
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// Verifies server certificates for outbound fabric connections. Chain
/// validation is delegated to [`WebPkiServerVerifier`]; endpoint identity is
/// established via `allowed-subject-names` instead of strict hostname matching,
/// supporting SPIFFE URI-SAN certificates while still rejecting foreign peers
/// sharing the same CA.
#[derive(Debug)]
pub(super) struct SubjectNameServerVerifier {
    pub(super) inner: Arc<WebPkiServerVerifier>,
    pub(super) allowed_patterns: Vec<String>,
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
            // Expected for SPIFFE URI-SAN certs where dialed IP/host is not a SAN;
            // the subject-name check below establishes endpoint identity.
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. },
            )) => ServerCertVerified::assertion(),
            Err(e) => return Err(e),
        };

        // `"*"` explicitly opts into CA-only trust (covers certs with no CN/SANs).
        let ca_only = self.allowed_patterns.iter().any(|s| s == "*");
        if !ca_only && !cert_subject_matches(end_entity, &self.allowed_patterns) {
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
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use rustls::RootCertStore;

    use super::*;
    use crate::network::tls::install_default_crypto_provider;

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
        params.self_signed(&key_pair).unwrap().der().clone()
    }

    #[test]
    fn glob_matching_treats_only_star_as_wildcard() {
        let cases = [
            ("*", "", true),
            ("*", "anything", true),
            ("exact", "exact", true),
            ("exact", "exact2", false),
            ("restate-*", "restate-node-1", true),
            ("restate-*", "other-node-1", false),
            ("spiffe://domain/*", "spiffe://domain/ns/a/sa/b", true),
            (
                "spiffe://domain/*/admin",
                "spiffe://domain/staging/admin",
                true,
            ),
            (
                "spiffe://domain/*/admin",
                "spiffe://domain/staging/worker",
                false,
            ),
            // `?` must match literally, not as a single-character wildcard.
            ("node-?", "node-?", true),
            ("node-?", "node-1", false),
            ("a**b", "a123b", true),
            ("", "", true),
            ("", "x", false),
        ];
        for (pattern, value, expected) in cases {
            assert_eq!(
                glob_match(pattern, value),
                expected,
                "glob_match({pattern:?}, {value:?})"
            );
        }
    }

    #[test]
    fn subject_verifier_matches_cn_dns_and_uri_sans() {
        let patterns = |ps: &[&str]| ps.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();

        let spiffe = patterns(&["spiffe://svc.pin220.com/restate-agents/*"]);
        assert!(cert_subject_matches(
            &generate_cert(
                "irrelevant-cn",
                &["spiffe://svc.pin220.com/restate-agents/staging/admin"],
                &[],
            ),
            &spiffe,
        ));
        assert!(!cert_subject_matches(
            &generate_cert(
                "other-service",
                &["spiffe://svc.pin220.com/other-service/staging/worker"],
                &[],
            ),
            &spiffe,
        ));
        assert!(!cert_subject_matches(
            &generate_cert("unrelated-cn", &[], &[]),
            &spiffe,
        ));

        let dns = patterns(&["restate-*.internal"]);
        assert!(cert_subject_matches(
            &generate_cert("irrelevant", &[], &["restate-node1.internal"]),
            &dns,
        ));

        let cn = patterns(&["restate-*"]);
        assert!(cert_subject_matches(
            &generate_cert("restate-admin", &["spiffe://other/id"], &[]),
            &cn,
        ));
        assert!(!cert_subject_matches(
            &generate_cert("kafka-broker-1", &[], &[]),
            &cn,
        ));

        // Corrupt DER must fail closed, never panic.
        assert!(!cert_subject_matches(
            &CertificateDer::from(vec![0xff, 0x00, 0x13]),
            &patterns(&["*"]),
        ));
    }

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

        assert!(
            verifier
                .verify_server_cert(
                    &sign_leaf("spiffe://domain/restate/node-1"),
                    &[],
                    &server_name,
                    &[],
                    now,
                )
                .is_ok()
        );
        assert!(
            verifier
                .verify_server_cert(
                    &sign_leaf("spiffe://domain/other-service/node-1"),
                    &[],
                    &server_name,
                    &[],
                    now,
                )
                .is_err()
        );

        let self_signed = generate_cert("x", &["spiffe://domain/restate/node-1"], &[]);
        assert!(
            verifier
                .verify_server_cert(&self_signed, &[], &server_name, &[], now)
                .is_err()
        );

        let ca_only = SubjectNameServerVerifier {
            inner: verifier.inner,
            allowed_patterns: vec!["*".to_owned()],
        };
        assert!(
            ca_only
                .verify_server_cert(
                    &sign_leaf("spiffe://domain/other-service/node-1"),
                    &[],
                    &server_name,
                    &[],
                    now,
                )
                .is_ok()
        );
        assert!(
            ca_only
                .verify_server_cert(&self_signed, &[], &server_name, &[], now)
                .is_err()
        );
    }

    /// Independent dynamic-programming reference oracle for `*`-only glob matching.
    fn reference_star_match(pattern: &str, value: &str) -> bool {
        let p: Vec<char> = pattern.chars().collect();
        let v: Vec<char> = value.chars().collect();
        let mut dp = vec![false; v.len() + 1];
        dp[0] = true;
        for &pc in &p {
            let mut next = vec![false; v.len() + 1];
            if pc == '*' {
                let mut seen = false;
                for j in 0..=v.len() {
                    seen |= dp[j];
                    next[j] = seen;
                }
            } else {
                for j in 0..v.len() {
                    if dp[j] && pc == v[j] {
                        next[j + 1] = true;
                    }
                }
            }
            dp = next;
        }
        dp[v.len()]
    }

    mod prop_tests {
        use proptest::prelude::*;

        use super::*;

        const ALPHABET: &[char] = &['a', 'b', '*', '?', '.', '/', ':', '-', '\0'];

        fn small_string(max_len: usize) -> impl Strategy<Value = String> {
            proptest::collection::vec(proptest::sample::select(ALPHABET), 0..=max_len)
                .prop_map(|chars| chars.into_iter().collect())
        }

        proptest! {
            #![proptest_config(ProptestConfig {
                failure_persistence: None,
                ..ProptestConfig::default()
            })]

            #[test]
            fn glob_match_agrees_with_star_only_oracle(
                pattern in small_string(16),
                value in small_string(20),
            ) {
                if pattern.contains('\0') {
                    // Fail closed: NUL must never act as a single-char wildcard.
                    prop_assert!(!glob_match(&pattern, &value));
                } else {
                    prop_assert_eq!(
                        glob_match(&pattern, &value),
                        reference_star_match(&pattern, &value),
                        "pattern={:?} value={:?}",
                        pattern,
                        value
                    );
                }
            }

            #[test]
            fn malformed_der_never_panics_and_fails_closed(
                bytes in proptest::collection::vec(any::<u8>(), 0..512),
                pattern in small_string(16),
            ) {
                let der = CertificateDer::from(bytes);
                let matched = cert_subject_matches(&der, &[pattern, "*".to_owned()]);
                // Random byte slices are overwhelmingly not valid X.509; if x509-parser
                // rejects them, `cert_subject_matches` must fail closed without panicking.
                if X509Certificate::from_der(der.as_ref()).is_err() {
                    prop_assert!(!matched);
                }
            }
        }
    }
}
