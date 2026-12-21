// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;
use std::fmt::{Debug, Formatter};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use hyper::HeaderMap;
use hyper::header::{HeaderName, HeaderValue};

use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::Serialize;
use tracing::info;

pub(crate) struct SigningKey {
    header: jsonwebtoken::Header,
    key: jsonwebtoken::EncodingKey,
    /// Leeway applied symmetrically around the issuing time to derive the token's `nbf` and `exp`.
    expiration: Duration,
}

impl Debug for SigningKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("SigningKey(")?;
        f.write_str(self.header.kid.as_ref().unwrap().as_str())?;
        f.write_str(")")
    }
}

impl SigningKey {
    pub(crate) fn from_pem_file(
        request_identity_private_key_pem_file: PathBuf,
        expiration: Duration,
    ) -> Result<Self, SigningPrivateKeyReadError> {
        let pem_bytes = std::fs::read(request_identity_private_key_pem_file.as_path())?;
        let mut pems = pem::parse_many(pem_bytes)?;
        if pems.len() != 1 {
            return Err(SigningPrivateKeyReadError::OneKeyExpected(pems.len()));
        };
        let pem_bytes = pems.pop().unwrap().into_contents();

        let keypair = Ed25519KeyPair::from_pkcs8_maybe_unchecked(pem_bytes.as_slice())
            .map_err(SigningPrivateKeyReadError::KeyRejected)?;
        let kid = format!(
            "publickeyv1_{}",
            bs58::encode(keypair.public_key()).into_string()
        );
        let key = jsonwebtoken::EncodingKey::from_ed_der(pem_bytes.as_slice());

        info!(
            kid,
            path = %request_identity_private_key_pem_file.display(),
            "Loaded request identity key"
        );

        Ok(Self {
            header: jsonwebtoken::Header {
                typ: Some("JWT".into()),
                kid: Some(kid),
                alg: jsonwebtoken::Algorithm::EdDSA,
                ..Default::default()
            },
            key,
            expiration,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SigningPrivateKeyReadError {
    #[error("Only one private key in PEM format is expected, found {0}")]
    OneKeyExpected(usize),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Pem(#[from] pem::PemError),
    #[error("Key was rejected by ring: {0}")]
    KeyRejected(ring::error::KeyRejected),
}

pub struct Signer<'key, 'aud> {
    claims: Claims<'aud>,
    signing_key: &'key SigningKey,
}

/// The claims of a v1 request identity token.
///
/// `aud` is the path relative to the deployment URL, for example `/invoke/Greeter/greet`. It does
/// not include the deployment's base path, so a receiver that sees the whole path cannot tell
/// where the relative part starts. `target` closes that gap for HTTP deployments.
#[derive(Serialize)]
pub(crate) struct Claims<'aud> {
    aud: &'aud str,
    exp: u64,
    iat: u64,
    nbf: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    sub: Option<&'aud str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<RequestTarget<'aud>>,
}

/// The `target` claim: the request exactly as restate-server sends it.
///
/// Serialized as `{"method": "POST", "path_and_query": "/base/invoke/Greeter/greet"}`.
/// For an HTTP deployment, `path_and_query` is the deployment's base path joined with `aud`,
/// followed by `?` and the query when the URL carries one, byte for byte as it appears in the
/// request line. A Lambda deployment has no URL, so its `path_and_query` is the relative path.
/// Every token a current server signs carries `target`. Verifiers that do not know the claim
/// ignore it.
#[derive(Serialize)]
pub(crate) struct RequestTarget<'a> {
    method: &'a str,
    path_and_query: &'a str,
}

impl<'a> RequestTarget<'a> {
    pub(crate) fn new(method: &'a str, path_and_query: &'a str) -> Self {
        Self {
            method,
            path_and_query,
        }
    }
}

const JWT_HEADER: HeaderName = HeaderName::from_static("x-restate-jwt-v1");

impl<'key, 'aud> Signer<'key, 'aud> {
    const SCHEME: HeaderValue = HeaderValue::from_static("v1");

    pub(crate) fn new(
        path: &'aud str,
        target: Option<RequestTarget<'aud>>,
        sub: Option<&'aud str>,
        signing_key: &'key SigningKey,
    ) -> Self {
        let unix_seconds = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("duration since Unix epoch should be well-defined")
            .as_secs();

        let leeway_seconds = signing_key.expiration.as_secs();

        Self {
            claims: Claims {
                aud: path,
                nbf: unix_seconds.saturating_sub(leeway_seconds),
                iat: unix_seconds,
                exp: unix_seconds.saturating_add(leeway_seconds),
                sub,
                target,
            },
            signing_key,
        }
    }
}

impl super::SignRequest for Signer<'_, '_> {
    type Error = jsonwebtoken::errors::Error;
    fn insert_identity(self, mut headers: HeaderMap) -> Result<HeaderMap, Self::Error> {
        let jwt = jsonwebtoken::encode(
            &self.signing_key.header,
            &self.claims,
            &self.signing_key.key,
        )?;

        headers.insert(super::SCHEME_HEADER, Self::SCHEME);
        headers.insert(
            JWT_HEADER,
            jwt.try_into()
                .expect("jsonwebtokens must never have non-ascii characters"),
        );

        Ok(headers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::request_identity::SignRequest;

    use std::collections::HashSet;
    use std::io::Write;

    static PRIVATE_KEY: &[u8] = br#"-----BEGIN PRIVATE KEY-----
MC4CAQAwBQYDK2VwBCIEIPe++4ZTPQDF81otpoU/mOGHC2vOAVp9WbiCblvn3nXO
-----END PRIVATE KEY-----"#;
    static PUBLIC_KEY: &[u8] = br#"-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAj5BTvH+WJo0QGHm2hdLOuk6P7szKgTQxmpnnmZe/DcU=
-----END PUBLIC KEY-----"#;

    #[test]
    fn read_key() {
        let mut pemfile = tempfile::NamedTempFile::new().unwrap();
        pemfile.write_all(PRIVATE_KEY).unwrap();

        let key = SigningKey::from_pem_file(pemfile.path().to_path_buf(), Duration::from_secs(60))
            .unwrap();

        assert_eq!(
            key.header.kid.unwrap(),
            "publickeyv1_AfQwmwfgEZhrWpvv8N52SHpRtZqGGaFr4AZN6qtYWSiY"
        )
    }

    #[derive(serde::Deserialize)]
    struct Claims {
        aud: String,
        exp: u64,
        iat: u64,
        nbf: u64,
        #[serde(default)]
        sub: Option<String>,
        #[serde(default)]
        target: Option<DecodedTarget>,
    }

    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct DecodedTarget {
        method: String,
        path_and_query: String,
    }

    #[test]
    fn sign() {
        let mut pemfile = tempfile::NamedTempFile::new().unwrap();
        pemfile.write_all(PRIVATE_KEY).unwrap();

        let key = SigningKey::from_pem_file(pemfile.path().to_path_buf(), Duration::from_secs(60))
            .unwrap();
        let signer = Signer::new("/invoke/foo", None, None, &key);

        let headers = signer.insert_identity(HeaderMap::new()).unwrap();

        assert_eq!(
            headers
                .get("x-restate-signature-scheme")
                .expect("signature scheme header must be present"),
            &Signer::SCHEME
        );

        let jwt = headers
            .get("x-restate-jwt-v1")
            .expect("jwt must be present");

        let decoding_key = jsonwebtoken::DecodingKey::from_ed_pem(PUBLIC_KEY).unwrap();

        let mut validate = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::EdDSA);
        validate.required_spec_claims =
            HashSet::from(["aud".into(), "exp".into(), "iat".into(), "nbf".into()]);
        validate.leeway = 0;
        validate.reject_tokens_expiring_in_less_than = 0;
        validate.validate_exp = true;
        validate.validate_nbf = true;
        validate.set_audience(&["/invoke/foo"]);

        let decoded =
            jsonwebtoken::decode::<Claims>(jwt.to_str().unwrap(), &decoding_key, &validate)
                .expect("jwt must decode successfully");

        assert_eq!(
            decoded.header.kid.unwrap(),
            "publickeyv1_AfQwmwfgEZhrWpvv8N52SHpRtZqGGaFr4AZN6qtYWSiY"
        );
        assert_eq!(decoded.header.typ.unwrap(), "JWT");
        assert_eq!(decoded.header.alg, jsonwebtoken::Algorithm::EdDSA);
        assert_eq!(decoded.claims.aud, "/invoke/foo");
        assert_eq!(decoded.claims.exp - decoded.claims.iat, 60);
        assert_eq!(decoded.claims.iat - decoded.claims.nbf, 60);
        assert_eq!(decoded.claims.sub, None);
        assert_eq!(decoded.claims.target, None);
    }

    #[test]
    fn sign_honors_custom_expiration() {
        let mut pemfile = tempfile::NamedTempFile::new().unwrap();
        pemfile.write_all(PRIVATE_KEY).unwrap();

        let key = SigningKey::from_pem_file(pemfile.path().to_path_buf(), Duration::from_secs(300))
            .unwrap();
        let headers = Signer::new("/invoke/foo", None, None, &key)
            .insert_identity(HeaderMap::new())
            .unwrap();

        let jwt = headers
            .get("x-restate-jwt-v1")
            .expect("jwt must be present");
        let decoding_key = jsonwebtoken::DecodingKey::from_ed_pem(PUBLIC_KEY).unwrap();

        let mut validate = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::EdDSA);
        validate.required_spec_claims =
            HashSet::from(["aud".into(), "exp".into(), "iat".into(), "nbf".into()]);
        validate.leeway = 0;
        validate.validate_exp = true;
        validate.validate_nbf = true;
        validate.set_audience(&["/invoke/foo"]);

        let decoded =
            jsonwebtoken::decode::<Claims>(jwt.to_str().unwrap(), &decoding_key, &validate)
                .expect("jwt must decode successfully");

        assert_eq!(decoded.claims.exp - decoded.claims.iat, 300);
        assert_eq!(decoded.claims.iat - decoded.claims.nbf, 300);
    }

    #[test]
    fn sign_with_sub_and_target() {
        let mut pemfile = tempfile::NamedTempFile::new().unwrap();
        pemfile.write_all(PRIVATE_KEY).unwrap();

        let key = SigningKey::from_pem_file(pemfile.path().to_path_buf(), Duration::from_secs(60))
            .unwrap();
        let signer = Signer::new(
            "/invoke/foo",
            Some(RequestTarget::new("POST", "/base/invoke/foo?tenant=a")),
            Some("somekey"),
            &key,
        );

        let headers = signer.insert_identity(HeaderMap::new()).unwrap();

        assert_eq!(
            headers
                .get("x-restate-signature-scheme")
                .expect("signature scheme header must be present"),
            &Signer::SCHEME
        );

        let jwt = headers
            .get("x-restate-jwt-v1")
            .expect("jwt must be present");

        let decoding_key = jsonwebtoken::DecodingKey::from_ed_pem(PUBLIC_KEY).unwrap();

        let mut validate = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::EdDSA);
        validate.required_spec_claims =
            HashSet::from(["aud".into(), "exp".into(), "iat".into(), "nbf".into()]);
        validate.leeway = 0;
        validate.reject_tokens_expiring_in_less_than = 0;
        validate.validate_exp = true;
        validate.validate_nbf = true;
        validate.set_audience(&["/invoke/foo"]);

        let decoded =
            jsonwebtoken::decode::<Claims>(jwt.to_str().unwrap(), &decoding_key, &validate)
                .expect("jwt must decode successfully");

        assert_eq!(
            decoded.header.kid.unwrap(),
            "publickeyv1_AfQwmwfgEZhrWpvv8N52SHpRtZqGGaFr4AZN6qtYWSiY"
        );
        assert_eq!(decoded.header.typ.unwrap(), "JWT");
        assert_eq!(decoded.header.alg, jsonwebtoken::Algorithm::EdDSA);
        assert_eq!(decoded.claims.aud, "/invoke/foo");
        assert_eq!(decoded.claims.exp - decoded.claims.iat, 60);
        assert_eq!(decoded.claims.iat - decoded.claims.nbf, 60);
        assert_eq!(decoded.claims.sub, Some("somekey".to_string()));
        assert_eq!(
            decoded.claims.target,
            Some(DecodedTarget {
                method: "POST".into(),
                path_and_query: "/base/invoke/foo?tenant=a".into(),
            })
        );
    }

    #[test]
    fn insert_identity_overwrites_colliding_headers() {
        let mut pemfile = tempfile::NamedTempFile::new().unwrap();
        pemfile.write_all(PRIVATE_KEY).unwrap();

        let key = SigningKey::from_pem_file(pemfile.path().to_path_buf(), Duration::from_secs(60))
            .unwrap();
        let mut existing = HeaderMap::new();
        existing.insert("x-restate-signature-scheme", "forged".parse().unwrap());
        existing.insert("x-restate-jwt-v1", "forged".parse().unwrap());

        let headers = Signer::new("/invoke/foo", None, None, &key)
            .insert_identity(existing)
            .unwrap();

        assert_eq!(
            headers
                .get_all("x-restate-signature-scheme")
                .iter()
                .collect::<Vec<_>>(),
            [&Signer::SCHEME]
        );
        let jwts = headers
            .get_all("x-restate-jwt-v1")
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(jwts.len(), 1);
        assert_ne!(jwts[0], "forged");
    }
}
