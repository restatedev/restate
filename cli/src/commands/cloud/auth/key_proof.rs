// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::hkdf::{HKDF_SHA256, KeyType, Salt};
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::Ed25519KeyPair;
use serde::Serialize;

const DERIVATION_INFO: &str = "restate-key-proof/v1";
const SECRET_BYTES: usize = 32;
const JTI_BYTES: usize = 16;
const JTI_LEN: usize = 22;
const KEY_PROOF_JWT_TYPE: &str = "restate-key-proof+jwt";
const KEY_PROOF_ALG: &str = "EdDSA";

struct SeedLen;

impl KeyType for SeedLen {
    fn len(&self) -> usize {
        SECRET_BYTES
    }
}

/// An environment API key split into its public id and secret bytes.
/// Deliberately not `Debug`: the secret must never be printed.
pub struct ApiKey {
    pub key_id: String,
    pub secret_bytes: [u8; SECRET_BYTES],
}

impl ApiKey {
    /// Parses `key_<id>.<base58 secret>`.
    pub fn parse(raw: &str) -> Result<Self> {
        let (key_id, encoded_secret) = raw
            .trim()
            .split_once('.')
            .context("An API key must have the form `key_<id>.<base58 secret>`")?;
        if !key_id.starts_with("key_") || key_id.len() == "key_".len() {
            bail!("An API key id must start with `key_` and name a key");
        }
        let secret = bs58::decode(encoded_secret)
            .into_vec()
            .context("The API key secret is not valid base58")?;
        let secret_bytes = secret
            .try_into()
            .map_err(|_| anyhow!("An API key secret must decode to {SECRET_BYTES} bytes"))?;
        Ok(Self {
            key_id: key_id.to_owned(),
            secret_bytes,
        })
    }
}

pub struct ProofKeyPair {
    key_pair: Ed25519KeyPair,
}

impl ProofKeyPair {
    #[cfg(test)]
    pub fn public_key_base64url(&self) -> String {
        use ring::signature::KeyPair;

        URL_SAFE_NO_PAD.encode(self.key_pair.public_key().as_ref())
    }
}

/// Derives the deterministic Ed25519 proof key pair from the 32-byte API key secret using
/// `HKDF-SHA256(secret, empty salt, "restate-key-proof/v1", 32 bytes)`.
pub fn derive_proof_key_pair(secret_bytes: &[u8]) -> Result<ProofKeyPair> {
    if secret_bytes.len() != SECRET_BYTES {
        bail!("An API key secret must be {SECRET_BYTES} bytes");
    }
    let prk = Salt::new(HKDF_SHA256, &[]).extract(secret_bytes);
    let mut seed = [0u8; SECRET_BYTES];
    prk.expand(&[DERIVATION_INFO.as_bytes()], SeedLen)
        .map_err(|_| anyhow!("Failed to derive key proof seed"))?
        .fill(&mut seed)
        .map_err(|_| anyhow!("Failed to derive key proof seed"))?;

    let key_pair = Ed25519KeyPair::from_seed_unchecked(&seed)
        .map_err(|_| anyhow!("Derived key proof seed is invalid"))?;
    Ok(ProofKeyPair { key_pair })
}

pub struct KeyProofInput<'a> {
    pub key_id: &'a str,
    pub secret_bytes: &'a [u8],
    pub htm: &'a str,
    pub htu: &'a str,
    pub now_seconds: i64,
    pub jti: Option<&'a str>,
}

/// Builds a compact JWS proof of possession bound to one HTTP method and STS exchange URL.
pub fn build_key_proof(input: &KeyProofInput<'_>) -> Result<String> {
    let jti = match input.jti {
        Some(jti) => jti.to_owned(),
        None => {
            let mut bytes = [0u8; JTI_BYTES];
            SystemRandom::new()
                .fill(&mut bytes)
                .map_err(|_| anyhow!("System random number generator failed"))?;
            URL_SAFE_NO_PAD.encode(bytes)
        }
    };
    if !valid_jti(&jti) {
        bail!("A key proof jti must be exactly {JTI_LEN} base64url characters");
    }

    let header = Header {
        typ: KEY_PROOF_JWT_TYPE,
        alg: KEY_PROOF_ALG,
        kid: input.key_id,
    };
    let claims = Claims {
        jti: &jti,
        iat: input.now_seconds,
        htm: input.htm,
        htu: input.htu,
    };
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header)?),
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims)?)
    );
    let key_pair = derive_proof_key_pair(input.secret_bytes)?;
    let signature = key_pair.key_pair.sign(signing_input.as_bytes());
    Ok(format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    ))
}

fn valid_jti(jti: &str) -> bool {
    jti.len() == JTI_LEN
        && jti
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

#[derive(Serialize)]
struct Header<'a> {
    typ: &'static str,
    alg: &'static str,
    kid: &'a str,
}

#[derive(Serialize)]
struct Claims<'a> {
    jti: &'a str,
    iat: i64,
    htm: &'a str,
    htu: &'a str,
}

#[cfg(test)]
mod tests {
    use ring::signature::{ED25519, UnparsedPublicKey};

    use super::*;

    #[test]
    fn key_proof_matches_shared_vector_byte_for_byte_and_rejects_malformed_keys() {
        // Test vector from restate-cloud test/fixtures/sts/key-proof/basic.json.
        let raw_key = "key_10vykeyidentifier.8hZCgEh3mtrMxvMqcyVCumtvBQxLFdsUqihJN7eCpu8L";
        let expected_key_id = "key_10vykeyidentifier";
        let expected_public_key = "MbqfMZ6r0qZCrYHIechsxEurUvV8DBoyLKW27gJQeQ8";
        let expected_proof = concat!(
            "eyJ0eXAiOiJyZXN0YXRlLWtleS1wcm9vZitqd3QiLCJhbGciOiJFZERTQSIsImtpZCI6ImtleV8xMHZ5a2V5aWRlbnRpZmllciJ9.",
            "eyJqdGkiOiJmaXh0dXJlLXByb29mLWp0aS0wMDAxIiwiaWF0IjoxNzY3MjI1NjAwLCJodG0iOiJQT1NUIiwiaHR1IjoiaHR0cHM6Ly9zdHMuZGV2LnJlc3RhdGUuY2xvdWQvb2F1dGgvdG9rZW4ifQ.",
            "Dyp0rM9EXC7bDVlLZ5IlBNquH4Cij1kMaFKvNyqAy6h18pZW_9XIUFNRJr7ey4r7Lo-QUT8EZxO2difhbFIHBQ"
        );

        let key = ApiKey::parse(raw_key).unwrap();
        assert_eq!(key.key_id, expected_key_id);
        let derived = derive_proof_key_pair(&key.secret_bytes).unwrap();
        assert_eq!(derived.public_key_base64url(), expected_public_key);

        // Matches test/fixtures/sts/key-proof/basic.json (uses the pre-tunnel `sts.dev` fixture htu).
        let proof = build_key_proof(&KeyProofInput {
            key_id: &key.key_id,
            secret_bytes: &key.secret_bytes,
            htm: "POST",
            htu: "https://sts.dev.restate.cloud/oauth/token",
            now_seconds: 1767225600,
            jti: Some("fixture-proof-jti-0001"),
        })
        .unwrap();
        assert_eq!(proof, expected_proof);

        // Fresh random JTI also signs validly against the derived public key.
        let random_proof = build_key_proof(&KeyProofInput {
            key_id: &key.key_id,
            secret_bytes: &key.secret_bytes,
            htm: "POST",
            htu: "https://sts.restate.cloud/oauth/token",
            now_seconds: 1767225600,
            jti: None,
        })
        .unwrap();
        let (signing_input, sig_b64) = random_proof.rsplit_once('.').unwrap();
        let pub_bytes = URL_SAFE_NO_PAD.decode(expected_public_key).unwrap();
        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).unwrap();
        UnparsedPublicKey::new(&ED25519, &pub_bytes)
            .verify(signing_input.as_bytes(), &sig_bytes)
            .unwrap();

        for bad in [
            "not-a-key",
            "key_.11111111111111111111111111111111",
            "usr_123.11111111111111111111111111111111",
            "key_abc.not_base58!",
            "key_abc.1234",
        ] {
            assert!(ApiKey::parse(bad).is_err(), "{bad}");
        }
    }
}
