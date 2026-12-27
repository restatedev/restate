// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A wrapper client for Restate Cloud HTTP service.

use std::time::Duration;

use http::StatusCode;
use serde::{Serialize, de::DeserializeOwned};
use tracing::{debug, info};
use url::Url;

use restate_cli_util::CliContext;

use crate::build_info;
use crate::cli_env::CliEnv;

use super::super::errors::{ApiError, ApiErrorBody, ClientError, retry_after_secs};

/// A lazy wrapper around a reqwest response that deserializes the body on
/// demand and decodes our custom error body on non-2xx responses.
pub struct Envelope<T> {
    inner: reqwest::Response,

    _phantom: std::marker::PhantomData<T>,
}

impl<T> Envelope<T>
where
    T: DeserializeOwned,
{
    pub fn status_code(&self) -> StatusCode {
        self.inner.status()
    }

    pub async fn into_body(self) -> Result<T, ClientError> {
        let http_status_code = self.inner.status();
        let url = self.inner.url().clone();
        if !self.status_code().is_success() {
            let retry_after_secs = retry_after_secs(self.inner.headers());
            let body = self.inner.text().await?;
            info!("Response from {} ({})", url, http_status_code);
            info!("  {}", body);
            // Wrap the error into ApiError
            return Err(ClientError::Api(ApiError {
                http_status_code,
                url: url.into(),
                retry_after_secs,
                body: ApiErrorBody::parse(body),
            }));
        }

        debug!("Response from {} ({})", url, http_status_code);
        let body = self.inner.text().await?;
        debug!("  {}", body);
        Ok(serde_json::from_str(&body)?)
    }
}

impl<T> From<reqwest::Response> for Envelope<T> {
    fn from(value: reqwest::Response) -> Self {
        Self {
            inner: value,
            _phantom: Default::default(),
        }
    }
}

/// A handy client for the Cloud HTTP service.
#[derive(Clone)]
pub struct CloudClient {
    pub(crate) inner: reqwest::Client,
    pub(crate) base_url: Url,
    pub(crate) access_token: String,
    pub(crate) request_timeout: Duration,
}

impl CloudClient {
    /// A client authenticated as the user of the current Cloud profile.
    pub async fn new(env: &CliEnv) -> anyhow::Result<Self> {
        Self::with_token(env, env.cloud_access_token().await?)
    }

    /// A client authenticated with `access_token`, e.g. one just obtained by logging in.
    pub fn with_token(env: &CliEnv, access_token: String) -> anyhow::Result<Self> {
        let raw_client = reqwest::Client::builder()
            .user_agent(format!(
                "{}/{} {}-{}",
                env!("CARGO_PKG_NAME"),
                build_info::RESTATE_CLI_VERSION,
                std::env::consts::OS,
                std::env::consts::ARCH,
            ))
            .connect_timeout(CliContext::get().connect_timeout())
            .build()?;

        Ok(Self {
            inner: raw_client,
            base_url: env.config.cloud.api_base_url(),
            access_token,
            request_timeout: CliContext::get().request_timeout(),
        })
    }

    /// Prepare a request builder for the given method and path.
    fn prepare(&self, method: reqwest::Method, path: Url) -> reqwest::RequestBuilder {
        self.inner
            .request(method, path)
            .timeout(self.request_timeout)
            .header(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_static("application/json"),
            )
            .bearer_auth(&self.access_token)
    }

    /// Prepare a request builder that encodes the body as JSON.
    fn prepare_with_body<B>(
        &self,
        method: reqwest::Method,
        path: Url,
        body: B,
    ) -> reqwest::RequestBuilder
    where
        B: Serialize,
    {
        self.prepare(method, path).json(&body)
    }

    /// Execute a request and return the response as a lazy Envelope.
    pub(crate) async fn run<T>(
        &self,
        method: reqwest::Method,
        path: Url,
    ) -> reqwest::Result<Envelope<T>>
    where
        T: DeserializeOwned + Send,
    {
        debug!("Sending request {} ({})", method, path);
        let request = self.prepare(method, path.clone());
        let resp = request.send().await?;
        debug!("Response from {} ({})", path, resp.status());
        Ok(resp.into())
    }

    pub(crate) async fn run_with_body<T, B>(
        &self,
        method: reqwest::Method,
        path: Url,
        body: B,
    ) -> reqwest::Result<Envelope<T>>
    where
        T: DeserializeOwned + Send,
        B: Serialize + std::fmt::Debug + Send,
    {
        debug!("Sending request {} ({}): {:?}", method, path, body);
        let request = self.prepare_with_body(method, path.clone(), body);
        let resp = request.send().await?;
        debug!("Response from {} ({})", path, resp.status());
        Ok(resp.into())
    }
}

// Ensure that CloudClient is Send + Sync. Compiler will fail if it's not.
const _: () = {
    const fn assert_send<T: Send + Sync>() {}
    assert_send::<CloudClient>();
};
