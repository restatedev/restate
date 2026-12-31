// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Request identity v2: a compact JWS signed with ML-DSA-65 (FIPS 204, RFC 9964), carrying the
//! same claims as v1. The public key is `publickeyv2_` followed by the base58 encoding of the raw
//! ML-DSA-65 public key, and `kid` is the RFC 7638 thumbprint of its `AKP` JWK.

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use aws_lc_rs::digest;
use aws_lc_rs::signature::{KeyPair, ML_DSA_65_SIGNING, PqdsaKeyPair};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hyper::HeaderMap;
use hyper::header::{HeaderName, HeaderValue};
use tracing::info;

use super::v1::{Claims, RequestTarget};

const JWT_HEADER: HeaderName = HeaderName::from_static("x-restate-jwt-v2");
const SCHEME: HeaderValue = HeaderValue::from_static("v2");

pub(crate) struct SigningKey {
    key_pair: PqdsaKeyPair,
    kid: String,
    /// Leeway applied symmetrically around the issuing time to derive the token's `nbf` and `exp`.
    expiration: Duration,
}

impl SigningKey {
    pub(crate) fn from_pem_file(
        path: PathBuf,
        expiration: Duration,
    ) -> Result<Self, SigningPrivateKeyReadError> {
        let mut pems = pem::parse_many(std::fs::read(&path)?)?;
        if pems.len() != 1 {
            return Err(SigningPrivateKeyReadError::OneKeyExpected(pems.len()));
        }
        let key_pair =
            PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, pems.pop().unwrap().contents())?;

        let jwk = format!(
            r#"{{"alg":"ML-DSA-65","kty":"AKP","pub":"{}"}}"#,
            URL_SAFE_NO_PAD.encode(key_pair.public_key())
        );
        let kid = URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, jwk.as_bytes()));
        let public_key = format!(
            "publickeyv2_{}",
            bs58::encode(key_pair.public_key()).into_string()
        );

        info!(
            kid,
            public_key,
            path = %path.display(),
            "Loaded ML-DSA-65 request identity key"
        );

        Ok(Self {
            key_pair,
            kid,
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
    #[error("ML-DSA-65 key was rejected: {0}")]
    KeyRejected(#[from] aws_lc_rs::error::KeyRejected),
}

#[derive(Debug, thiserror::Error)]
pub enum SignError {
    #[error(transparent)]
    Claims(#[from] serde_json::Error),
    #[error("ML-DSA-65 signing failed")]
    Sign(#[from] aws_lc_rs::error::Unspecified),
}

pub(crate) struct Signer<'key, 'aud> {
    claims: Claims<'aud>,
    signing_key: &'key SigningKey,
}

impl<'key, 'aud> Signer<'key, 'aud> {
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
    type Error = SignError;

    /// Adds `x-restate-jwt-v2`. It sets the scheme to `v2` only when no v1 token set it before,
    /// so with both keys configured, SDKs that only know v1 keep verifying the v1 token.
    fn insert_identity(self, mut headers: HeaderMap) -> Result<HeaderMap, Self::Error> {
        let header =
            serde_json::json!({"typ": "JWT", "alg": "ML-DSA-65", "kid": self.signing_key.kid});
        let mut jws = URL_SAFE_NO_PAD.encode(header.to_string());
        jws.push('.');
        URL_SAFE_NO_PAD.encode_string(serde_json::to_vec(&self.claims)?, &mut jws);

        // Pure ML-DSA with an empty context, as RFC 9964 requires
        let mut signature = vec![0; ML_DSA_65_SIGNING.signature_len()];
        self.signing_key
            .key_pair
            .sign(jws.as_bytes(), &mut signature)?;
        jws.push('.');
        URL_SAFE_NO_PAD.encode_string(signature, &mut jws);

        headers.entry(super::SCHEME_HEADER).or_insert(SCHEME);
        headers.insert(
            JWT_HEADER,
            jws.try_into()
                .expect("base64url JWS must never have non-ascii characters"),
        );
        Ok(headers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::Write;

    use aws_lc_rs::signature::{ML_DSA_65, UnparsedPublicKey};

    use crate::request_identity::{SignRequest, v1};

    /// From `openssl genpkey -algorithm ML-DSA-65 -provparam ml-dsa.output_formats=seed-only`.
    static PRIVATE_KEY: &[u8] = br#"-----BEGIN PRIVATE KEY-----
MDQCAQAwCwYJYIZIAWUDBAMSBCKAIAWDRSaUwOuN2vDM18gg/wssW8GnjeUWdYH3
MECtX4AA
-----END PRIVATE KEY-----"#;
    /// The RFC 7638 thumbprint of [`PRIVATE_KEY`]'s public key, computed with openssl.
    const KID: &str = "TC8DVw0rcdGeY1vm-0Dnkj0BndPal2YoBQpV0vlhcvY";

    static ED25519_PRIVATE_KEY: &[u8] = br#"-----BEGIN PRIVATE KEY-----
MC4CAQAwBQYDK2VwBCIEIPe++4ZTPQDF81otpoU/mOGHC2vOAVp9WbiCblvn3nXO
-----END PRIVATE KEY-----"#;
    static ED25519_PUBLIC_KEY: &[u8] = br#"-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAj5BTvH+WJo0QGHm2hdLOuk6P7szKgTQxmpnnmZe/DcU=
-----END PUBLIC KEY-----"#;

    fn pem_file(pem: &[u8]) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(pem).unwrap();
        file
    }

    fn ml_dsa_key() -> SigningKey {
        let file = pem_file(PRIVATE_KEY);
        SigningKey::from_pem_file(file.path().to_path_buf(), Duration::from_secs(60)).unwrap()
    }

    fn ed25519_key() -> v1::SigningKey {
        let file = pem_file(ED25519_PRIVATE_KEY);
        v1::SigningKey::from_pem_file(file.path().to_path_buf(), Duration::from_secs(60)).unwrap()
    }

    /// Signs the way `ServiceClient::call` does: v1 first, then v2.
    fn sign(ed25519: Option<&v1::SigningKey>, ml_dsa: Option<&SigningKey>) -> HeaderMap {
        let headers = ed25519
            .map(|key| v1::Signer::new("/invoke/foo", None, None, key))
            .insert_identity(HeaderMap::new())
            .unwrap();
        ml_dsa
            .map(|key| Signer::new("/invoke/foo", None, None, key))
            .insert_identity(headers)
            .unwrap()
    }

    /// Verifies a JWS signature with the ML-DSA-65 public key and returns its claims.
    fn verify(jwt: &str) -> Option<serde_json::Value> {
        let (input, signature) = jwt.rsplit_once('.')?;
        UnparsedPublicKey::new(&ML_DSA_65, ml_dsa_key().key_pair.public_key().as_ref())
            .verify(input.as_bytes(), &URL_SAFE_NO_PAD.decode(signature).ok()?)
            .ok()?;
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(input.split_once('.')?.1).ok()?).ok()
    }

    #[test]
    fn round_trip() {
        let key = ml_dsa_key();
        assert_eq!(key.kid, KID);
        let headers = sign(None, Some(&key));
        let jwt = headers["x-restate-jwt-v2"].to_str().unwrap();

        let claims = verify(jwt).expect("token must verify");
        assert_eq!(claims["aud"], "/invoke/foo");
        assert_eq!(
            claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(),
            60
        );

        let claims_start = jwt.find('.').unwrap() + 1;
        let mut tampered = jwt.to_owned();
        tampered.replace_range(claims_start..claims_start + 1, "X");
        assert_ne!(tampered, jwt);
        assert!(
            verify(&tampered).is_none(),
            "a tampered token must be refused"
        );
    }

    #[test]
    fn verifiers_refuse_the_other_algorithm() {
        let headers = sign(Some(&ed25519_key()), Some(&ml_dsa_key()));
        let v1_jwt = headers["x-restate-jwt-v1"].to_str().unwrap();
        let v2_jwt = headers["x-restate-jwt-v2"].to_str().unwrap();

        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::EdDSA);
        validation.set_audience(&["/invoke/foo"]);
        let ed25519 = jsonwebtoken::DecodingKey::from_ed_pem(ED25519_PUBLIC_KEY).unwrap();
        assert!(jsonwebtoken::decode::<serde_json::Value>(v1_jwt, &ed25519, &validation).is_ok());
        assert!(jsonwebtoken::decode::<serde_json::Value>(v2_jwt, &ed25519, &validation).is_err());

        assert!(verify(v2_jwt).is_some());
        assert!(verify(v1_jwt).is_none());
    }

    #[test]
    fn headers_for_each_key_setup() {
        let (ed25519, ml_dsa) = (ed25519_key(), ml_dsa_key());
        for (ed25519, ml_dsa, scheme, v1, v2) in [
            (Some(&ed25519), None, "v1", true, false),
            (Some(&ed25519), Some(&ml_dsa), "v1", true, true),
            (None, Some(&ml_dsa), "v2", false, true),
        ] {
            let headers = sign(ed25519, ml_dsa);
            assert_eq!(headers["x-restate-signature-scheme"], scheme);
            assert_eq!(headers.contains_key("x-restate-jwt-v1"), v1);
            assert_eq!(headers.contains_key("x-restate-jwt-v2"), v2);
        }
    }
}
