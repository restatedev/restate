// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::client::Envelope;

use super::CloudClient;
use types::*;

pub trait CloudClientInterface {
    async fn get_user_identity(&self) -> reqwest::Result<Envelope<GetUserIdentityResponse>>;
    async fn list_accounts(&self) -> reqwest::Result<Envelope<ListAccountsResponse>>;
    async fn list_environments(
        &self,
        account_id: &str,
    ) -> reqwest::Result<Envelope<ListEnvironmentsResponse>>;
    async fn describe_environment(
        &self,
        account_id: &str,
        environment_id: &str,
    ) -> reqwest::Result<Envelope<DescribeEnvironmentResponse>>;
    async fn create_api_key(
        &self,
        account_id: &str,
        request: CreateApiKeyRequest,
    ) -> reqwest::Result<Envelope<CreateApiKeyResponse>>;
}

impl CloudClientInterface for CloudClient {
    async fn get_user_identity(&self) -> reqwest::Result<Envelope<GetUserIdentityResponse>> {
        let url = self
            .base_url
            .join("/cloud/GetUserIdentity")
            .expect("Bad url!");

        self.run(reqwest::Method::POST, url).await
    }

    async fn list_accounts(&self) -> reqwest::Result<Envelope<ListAccountsResponse>> {
        let url = self.base_url.join("/cloud/ListAccounts").expect("Bad url!");

        self.run(reqwest::Method::POST, url).await
    }

    async fn list_environments(
        &self,
        account_id: &str,
    ) -> reqwest::Result<Envelope<ListEnvironmentsResponse>> {
        let url = self
            .base_url
            .join(&format!("/cloud/{account_id}/ListEnvironments"))
            .expect("Bad url!");

        self.run(reqwest::Method::POST, url).await
    }

    async fn describe_environment(
        &self,
        account_id: &str,
        environment_id: &str,
    ) -> reqwest::Result<Envelope<DescribeEnvironmentResponse>> {
        let url = self
            .base_url
            .join(&format!("/cloud/{account_id}/DescribeEnvironment"))
            .expect("Bad url!");

        self.run_with_body(
            reqwest::Method::POST,
            url,
            DescribeEnvironmentRequest {
                environment_id: environment_id.into(),
            },
        )
        .await
    }

    async fn create_api_key(
        &self,
        account_id: &str,
        request: CreateApiKeyRequest,
    ) -> reqwest::Result<Envelope<CreateApiKeyResponse>> {
        let url = self
            .base_url
            .join(&format!("/cloud/{account_id}/CreateApiKey"))
            .expect("Bad url!");

        self.run_with_body(reqwest::Method::POST, url, request)
            .await
    }
}

pub mod types {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct DescribeEnvironmentRequest {
        pub environment_id: String,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct DescribeEnvironmentResponse {
        pub environment_id: String,
        pub region: String,
        pub name: String,
        pub ingress_base_url: String,
        pub admin_base_url: String,
        pub proxy_base_url: String,
        pub tunnel_srv: String,
        pub signing_public_key: String,
    }

    /// Who the access token belongs to.
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct GetUserIdentityResponse {
        pub user_id: String,
        pub email: Option<String>,
        pub name: Option<String>,
        pub organization: Option<UserIdentityOrganization>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct UserIdentityOrganization {
        pub organization_id: String,
        pub name: String,
        #[serde(default)]
        pub roles: Vec<String>,
    }

    #[derive(Deserialize)]
    pub struct ListAccountsResponse {
        pub accounts: Vec<ListAccountsResponseAccountsItem>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ListAccountsResponseAccountsItem {
        pub account_id: String,
        pub name: String,
    }

    #[derive(Debug, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct CreateApiKeyRequest {
        pub environment_id: String,
        /// A `rst:role::…` role id.
        pub role_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub description: Option<String>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct CreateApiKeyResponse {
        pub key_id: String,
        pub role_id: String,
        /// The key itself, only ever returned here.
        pub api_key: String,
    }

    #[derive(Deserialize)]
    pub struct ListEnvironmentsResponse {
        pub environments: Vec<ListEnvironmentsResponseEnvironmentsItem>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct ListEnvironmentsResponseEnvironmentsItem {
        pub environment_id: String,
        pub name: String,
    }
}
