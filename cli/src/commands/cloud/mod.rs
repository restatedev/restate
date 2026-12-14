// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod auth;
mod config_discovery;
mod connect_sdk;
mod deployment_name;
mod environments;
mod login;
pub(crate) mod refresh;
mod tunnel;

use std::collections::BTreeMap;

use base64::Engine;
use cling::prelude::*;
use serde::{Deserialize, Serialize};
use tracing::debug;
use url::Url;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct CloudConfig {
    /// The Cloud environment of the profile, set by `restate cloud login`.
    #[serde(flatten)]
    pub environment_info: Option<EnvironmentInfo>,
    pub api_base_url: Option<Url>,
    pub client_id: Option<String>,
    /// The credentials of every user logged in, by user id: `[global.cloud.users.<id>]`.
    #[serde(default)]
    pub users: BTreeMap<String, UserCredentials>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct EnvironmentInfo {
    pub account_id: String,
    pub environment_id: String,
    /// The user whose credentials reach this environment; absent in profiles written before
    /// credentials were kept per user.
    pub user_id: Option<String>,
    pub account_name: Option<String>,
    pub environment_name: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct UserCredentials {
    pub email: Option<String>,
    #[serde(flatten)]
    pub credentials: Credentials,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Credentials {
    access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refresh_token: Option<String>,
}

pub const DEFAULT_API_BASE_URL: &str = "https://api.us.restate.cloud";
pub const DEFAULT_WORKOS_CLIENT_ID: &str = "client_01K8ZW3DSQK9D7PW0DT4DBRVSC";

impl CloudConfig {
    pub fn api_base_url(&self) -> Url {
        self.api_base_url
            .clone()
            .unwrap_or_else(|| Url::parse(DEFAULT_API_BASE_URL).expect("default API URL is valid"))
    }

    /// Returns the configured Cloud API base URL when it differs from the default production URL.
    pub fn custom_api_base_url(&self) -> Option<&Url> {
        let url = self.api_base_url.as_ref()?;
        let default = Url::parse(DEFAULT_API_BASE_URL).expect("default API URL is valid");
        (url != &default).then_some(url)
    }

    pub async fn resolve_workos_client_id(&self) -> anyhow::Result<String> {
        if let Some(client_id) = &self.client_id {
            debug!("Using configured WorkOS client_id={}", client_id);
            return Ok(client_id.clone());
        }

        let Some(api_base_url) = self.custom_api_base_url() else {
            debug!("Using built-in prod WorkOS client_id");
            return Ok(DEFAULT_WORKOS_CLIENT_ID.to_string());
        };

        let discovery_url = api_base_url
            .join(".auth-config")
            .expect("valid auth-config path");

        let config = config_discovery::fetch_auth_config(&discovery_url).await?;
        debug!("Discovered WorkOS client_id={}", config.client_id);
        Ok(config.client_id)
    }
}

impl Credentials {
    pub(crate) fn new(access_token: String, refresh_token: Option<String>) -> Self {
        Self {
            access_token,
            refresh_token: refresh_token.filter(|t| !t.is_empty()),
        }
    }

    pub(crate) fn decode_jwt_claims(token: &str) -> Option<TokenClaims> {
        let mut parts = token.split('.');
        let _header = parts.next()?;
        let payload = parts.next()?;
        let _sig = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        base64::prelude::BASE64_URL_SAFE_NO_PAD
            .decode(payload)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
    }

    pub(crate) fn claims(&self) -> anyhow::Result<TokenClaims> {
        Self::decode_jwt_claims(&self.access_token).ok_or_else(|| {
            anyhow::anyhow!(
                "Restate Cloud credentials are invalid; first run `restate cloud login`"
            )
        })
    }

    pub fn expiry(&self) -> anyhow::Result<chrono::DateTime<chrono::Utc>> {
        let claims = self.claims()?;
        chrono::DateTime::from_timestamp(claims.exp, 0).ok_or_else(|| {
            anyhow::anyhow!(
                "Restate Cloud credentials are invalid; first run `restate cloud login`"
            )
        })
    }

    pub fn refresh_token(&self) -> Option<&str> {
        self.refresh_token.as_deref().filter(|t| !t.is_empty())
    }

    pub fn has_refresh_token(&self) -> bool {
        self.refresh_token().is_some()
    }

    pub(crate) fn raw_access_token(&self) -> &str {
        &self.access_token
    }

    pub(crate) fn is_valid_at(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.expiry().is_ok_and(|exp| exp > now)
    }

    pub(crate) fn needs_refresh_at(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        skew: chrono::TimeDelta,
    ) -> bool {
        self.expiry().is_ok_and(|exp| exp <= now + skew)
    }
}

#[derive(Deserialize)]
pub(crate) struct TokenClaims {
    pub exp: i64,
    pub iss: Option<String>,
    pub sub: Option<String>,
}

#[derive(Run, Subcommand, Clone)]
#[clap(visible_alias = "c")]
pub enum Cloud {
    /// Log in to Restate Cloud in the browser, and store the token in the CLI config file
    ///
    /// Prints a URL and a code to confirm in the browser (opened automatically when possible),
    /// then waits for the login to complete. Needs a person: agents can't complete it.
    Login(login::Login),
    /// Experimental: manage Scoped Access Tokens and credentials for Restate Cloud
    #[clap(subcommand)]
    #[command(hide = true)]
    Auth(auth::Auth),
    ConnectSdk(connect_sdk::ConnectSdk),
    Tunnel(tunnel::Tunnel),
    /// Deprecated: use `restate cloud tunnel`
    #[clap(subcommand)]
    #[command(hide = true)]
    Environments(environments::Environments),
}
