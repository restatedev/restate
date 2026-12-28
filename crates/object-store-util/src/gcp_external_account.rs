// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Google Cloud workload identity federation from AWS.
//!
//! `object_store` only understands service account keys, authorized users and the GCE metadata
//! server (apache/arrow-rs-object-store#258). A process on AWS (EC2, ECS, EKS) can instead present
//! a signed `sts:GetCallerIdentity` request to Google's STS and receive a short-lived access token,
//! with no key file. This module reads the `external_account` credential configuration that
//! `gcloud iam workload-identity-pools create-cred-config --aws` writes, and implements that
//! exchange. AWS credentials come from the AWS SDK's default chain, so IMDSv2, ECS and web
//! identity credentials all work and are refreshed by the SDK.
//!
//! Reference: <https://google.aip.dev/auth/4117>

use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context, bail};
use aws_credential_types::Credentials;
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use futures::FutureExt;
use object_store::CredentialProvider;
use object_store::gcp::GcpCredential;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::debug;

/// Refresh this long before Google's token expires, so a request never carries a token that
/// expires in flight.
const REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);
const AWS_SUBJECT_TOKEN_TYPE: &str = "urn:ietf:params:aws:token-type:aws4_request";
const TOKEN_EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const ACCESS_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:access_token";
const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const DEFAULT_TOKEN_URL: &str = "https://sts.googleapis.com/v1/token";
const DEFAULT_VERIFICATION_URL: &str =
    "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15";

#[derive(Debug, Deserialize)]
struct CredentialType {
    #[serde(rename = "type")]
    kind: String,
}

/// The parts of an `external_account` credential configuration file this provider uses.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ExternalAccountConfig {
    audience: String,
    subject_token_type: String,
    token_url: Option<String>,
    service_account_impersonation_url: Option<String>,
    credential_source: AwsCredentialSource,
}

#[derive(Debug, Clone, Deserialize)]
struct AwsCredentialSource {
    environment_id: String,
    regional_cred_verification_url: Option<String>,
}

impl ExternalAccountConfig {
    /// Reads `path` and returns its configuration if it is an AWS `external_account` file, or
    /// `None` for any other credential type, which `object_store` handles itself.
    pub(crate) fn read_aws(path: &str) -> anyhow::Result<Option<Self>> {
        let contents = std::fs::read(path)
            .with_context(|| format!("Unable to read Google credentials file {path}"))?;
        Self::parse_aws(&contents)
    }

    fn parse_aws(contents: &[u8]) -> anyhow::Result<Option<Self>> {
        let kind: CredentialType =
            serde_json::from_slice(contents).context("Invalid Google credentials file")?;
        if kind.kind != "external_account" {
            return Ok(None);
        }
        let config: Self = serde_json::from_slice(contents)
            .context("Invalid Google external_account credentials file")?;
        if !config.credential_source.environment_id.starts_with("aws") {
            bail!(
                "Unsupported external_account credential source {:?}: only AWS is supported",
                config.credential_source.environment_id
            );
        }
        if config.subject_token_type != AWS_SUBJECT_TOKEN_TYPE {
            bail!(
                "Unsupported external_account subject token type {:?}",
                config.subject_token_type
            );
        }
        Ok(Some(config))
    }
}

#[derive(Debug, Serialize)]
struct SubjectTokenHeader {
    key: String,
    value: String,
}

/// Google's serialization of a signed AWS request, sent URL-encoded as the subject token.
#[derive(Debug, Serialize)]
struct SubjectToken {
    url: String,
    method: &'static str,
    headers: Vec<SubjectTokenHeader>,
}

/// Builds the subject token: a SigV4-signed `GetCallerIdentity` request that also signs the
/// `x-goog-cloud-target-resource` header, so the token is only valid for this provider.
fn aws_subject_token(
    config: &ExternalAccountConfig,
    credentials: &Credentials,
    region: &str,
    now: SystemTime,
) -> anyhow::Result<String> {
    let url = config
        .credential_source
        .regional_cred_verification_url
        .as_deref()
        .unwrap_or(DEFAULT_VERIFICATION_URL)
        .replace("{region}", region);
    let host = url::Url::parse(&url)
        .context("Invalid AWS verification URL")?
        .host_str()
        .context("AWS verification URL has no host")?
        .to_owned();
    let mut headers = vec![
        ("host".to_owned(), host),
        (
            "x-goog-cloud-target-resource".to_owned(),
            config.audience.clone(),
        ),
    ];

    let identity = credentials.clone().into();
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name("sts")
        .time(now)
        .settings(SigningSettings::default())
        .build()
        .context("Invalid AWS signing parameters")?
        .into();
    let signable = SignableRequest::new(
        "POST",
        &url,
        headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
        SignableBody::Bytes(&[]),
    )
    .context("Unable to sign the AWS verification request")?;
    let (instructions, _signature) = sign(signable, &params)
        .context("Unable to sign the AWS verification request")?
        .into_parts();
    let (signed_headers, _) = instructions.into_parts();
    headers.extend(
        signed_headers
            .into_iter()
            .map(|header| (header.name().to_owned(), header.value().to_owned())),
    );
    headers.sort();

    let token = SubjectToken {
        url,
        method: "POST",
        headers: headers
            .into_iter()
            .map(|(key, value)| SubjectTokenHeader { key, value })
            .collect(),
    };
    Ok(url::form_urlencoded::byte_serialize(serde_json::to_string(&token)?.as_bytes()).collect())
}

#[derive(Debug, Deserialize)]
struct StsResponse {
    access_token: String,
    expires_in: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImpersonationResponse {
    access_token: String,
    expire_time: String,
}

#[derive(Debug)]
struct CachedToken {
    credential: Arc<GcpCredential>,
    refresh_at: SystemTime,
}

/// A [`CredentialProvider`] for GCS that exchanges AWS credentials for Google access tokens.
#[derive(Debug)]
pub(crate) struct AwsFederatedCredentialProvider {
    config: ExternalAccountConfig,
    region: String,
    aws: crate::AwsSdkCredentialsProvider,
    http: reqwest::Client,
    cached: Mutex<Option<CachedToken>>,
}

impl AwsFederatedCredentialProvider {
    pub(crate) async fn new(config: ExternalAccountConfig) -> anyhow::Result<Self> {
        let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let region = sdk_config
            .region()
            .context("Unable to determine the AWS region for Google workload identity federation")?
            .to_string();
        let aws = crate::AwsSdkCredentialsProvider::new(&sdk_config)?;
        debug!(
            audience = config.audience,
            region, "Using AWS workload identity federation for Google Cloud Storage"
        );
        Ok(Self {
            config,
            region,
            aws,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .context("Unable to build HTTP client")?,
            cached: Mutex::new(None),
        })
    }

    async fn fetch(&self) -> anyhow::Result<CachedToken> {
        let aws = self
            .aws
            .get_credential()
            .await
            .context("Unable to obtain AWS credentials")?;
        let credentials = Credentials::new(
            aws.key_id.clone(),
            aws.secret_key.clone(),
            aws.token.clone(),
            None,
            "restate-gcp-federation",
        );
        let now = SystemTime::now();
        let subject_token = aws_subject_token(&self.config, &credentials, &self.region, now)?;

        let response = self
            .http
            .post(
                self.config
                    .token_url
                    .as_deref()
                    .unwrap_or(DEFAULT_TOKEN_URL),
            )
            .form(&[
                ("grant_type", TOKEN_EXCHANGE_GRANT),
                ("audience", &self.config.audience),
                ("scope", SCOPE),
                ("requested_token_type", ACCESS_TOKEN_TYPE),
                ("subject_token_type", AWS_SUBJECT_TOKEN_TYPE),
                ("subject_token", &subject_token),
            ])
            .send()
            .await
            .context("Google STS token exchange failed")?;
        let status = response.status();
        if !status.is_success() {
            // Google's error body names the reason (for example an attribute condition that did
            // not match) and contains no credential material.
            let body = response.text().await.unwrap_or_default();
            bail!("Google STS token exchange answered {status}: {body}");
        }
        let federated: StsResponse = response
            .json()
            .await
            .context("Invalid Google STS response")?;

        let Some(impersonation_url) = &self.config.service_account_impersonation_url else {
            let lifetime = Duration::from_secs(federated.expires_in.unwrap_or(3600));
            return Ok(CachedToken {
                credential: Arc::new(GcpCredential {
                    bearer: federated.access_token,
                }),
                refresh_at: now + lifetime.saturating_sub(REFRESH_MARGIN),
            });
        };

        let response = self
            .http
            .post(impersonation_url)
            .bearer_auth(&federated.access_token)
            .json(&serde_json::json!({ "scope": [SCOPE] }))
            .send()
            .await
            .context("Google service account impersonation failed")?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            bail!("Google service account impersonation answered {status}: {body}");
        }
        let impersonated: ImpersonationResponse = response
            .json()
            .await
            .context("Invalid Google impersonation response")?;
        let expires_at: SystemTime = impersonated
            .expire_time
            .parse::<jiff::Timestamp>()
            .context("Invalid expiry in Google impersonation response")?
            .into();
        Ok(CachedToken {
            credential: Arc::new(GcpCredential {
                bearer: impersonated.access_token,
            }),
            refresh_at: expires_at
                .checked_sub(REFRESH_MARGIN)
                .unwrap_or(SystemTime::UNIX_EPOCH),
        })
    }
}

impl CredentialProvider for AwsFederatedCredentialProvider {
    type Credential = GcpCredential;

    fn get_credential<'a, 'async_trait>(
        &'a self,
    ) -> Pin<
        Box<
            dyn std::future::Future<Output = object_store::Result<Arc<Self::Credential>>>
                + Send
                + 'async_trait,
        >,
    >
    where
        Self: 'async_trait,
        'a: 'async_trait,
    {
        async {
            // Holding the lock across the exchange makes concurrent requests wait for one refresh
            // instead of each starting their own.
            let mut cached = self.cached.lock().await;
            if let Some(token) = cached.as_ref()
                && SystemTime::now() < token.refresh_at
            {
                return Ok(Arc::clone(&token.credential));
            }
            let token = self
                .fetch()
                .await
                .map_err(|e| object_store::Error::Unauthenticated {
                    path: "<n/a>".to_string(),
                    source: e.into(),
                })?;
            let credential = Arc::clone(&token.credential);
            *cached = Some(token);
            Ok(credential)
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"{
      "universe_domain": "googleapis.com",
      "type": "external_account",
      "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/aws",
      "subject_token_type": "urn:ietf:params:aws:token-type:aws4_request",
      "token_url": "https://sts.googleapis.com/v1/token",
      "credential_source": {
        "environment_id": "aws1",
        "region_url": "http://169.254.169.254/latest/meta-data/placement/availability-zone",
        "url": "http://169.254.169.254/latest/meta-data/iam/security-credentials",
        "regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
        "imdsv2_session_token_url": "http://169.254.169.254/latest/api/token"
      }
    }"#;

    #[test]
    fn reads_only_aws_external_accounts() {
        let config = ExternalAccountConfig::parse_aws(CONFIG.as_bytes())
            .unwrap()
            .unwrap();
        assert!(config.service_account_impersonation_url.is_none());
        assert!(
            ExternalAccountConfig::parse_aws(br#"{"type":"service_account"}"#)
                .unwrap()
                .is_none()
        );
        let azure = CONFIG.replace("aws1", "azure1");
        assert!(ExternalAccountConfig::parse_aws(azure.as_bytes()).is_err());
    }

    #[test]
    fn subject_token_is_a_signed_caller_identity_request_bound_to_the_audience() {
        let config = ExternalAccountConfig::parse_aws(CONFIG.as_bytes())
            .unwrap()
            .unwrap();
        let credentials = Credentials::new(
            "AKIDEXAMPLE",
            "secret",
            Some("session".into()),
            None,
            "test",
        );
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let encoded = aws_subject_token(&config, &credentials, "us-east-1", now).unwrap();

        let decoded: String = url::form_urlencoded::parse(format!("t={encoded}").as_bytes())
            .next()
            .unwrap()
            .1
            .into_owned();
        let token: serde_json::Value = serde_json::from_str(&decoded).unwrap();
        assert_eq!(
            token["url"],
            "https://sts.us-east-1.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
        );
        assert_eq!(token["method"], "POST");
        let header = |name: &str| {
            token["headers"]
                .as_array()
                .unwrap()
                .iter()
                .find(|h| h["key"].as_str().unwrap().eq_ignore_ascii_case(name))
                .map(|h| h["value"].as_str().unwrap().to_owned())
        };
        assert_eq!(header("host").unwrap(), "sts.us-east-1.amazonaws.com");
        assert_eq!(header("x-amz-security-token").unwrap(), "session");
        assert_eq!(header("x-amz-date").unwrap(), "20270115T080000Z");
        let authorization = header("authorization").unwrap();
        assert!(authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20270115/us-east-1/sts/aws4_request"
        ));
        // Google rejects a token whose signature does not cover the target resource.
        assert!(authorization.contains("x-goog-cloud-target-resource"));
        assert_eq!(
            header("x-goog-cloud-target-resource").unwrap(),
            config.audience
        );
    }

    /// Replays the subject token against AWS STS, which is what Google does with it. Run with
    /// AWS credentials in the environment: `cargo nextest run -p restate-object-store-util
    /// --run-ignored only`.
    #[tokio::test]
    #[ignore = "needs AWS credentials and network"]
    async fn aws_accepts_the_subject_token() {
        let config = ExternalAccountConfig::parse_aws(CONFIG.as_bytes())
            .unwrap()
            .unwrap();
        let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .load()
            .await;
        let region = sdk_config.region().unwrap().to_string();
        let aws = crate::AwsSdkCredentialsProvider::new(&sdk_config)
            .unwrap()
            .get_credential()
            .await
            .unwrap();
        let credentials = Credentials::new(
            aws.key_id.clone(),
            aws.secret_key.clone(),
            aws.token.clone(),
            None,
            "test",
        );
        let encoded = aws_subject_token(&config, &credentials, &region, SystemTime::now()).unwrap();
        let decoded: String = url::form_urlencoded::parse(format!("t={encoded}").as_bytes())
            .next()
            .unwrap()
            .1
            .into_owned();
        let token: serde_json::Value = serde_json::from_str(&decoded).unwrap();
        let mut request = reqwest::Client::new().post(token["url"].as_str().unwrap());
        for header in token["headers"].as_array().unwrap() {
            request = request.header(
                header["key"].as_str().unwrap(),
                header["value"].as_str().unwrap(),
            );
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "{status}: {body}");
        assert!(body.contains("<Arn>"));
    }
}
