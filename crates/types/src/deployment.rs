// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// Per-deployment HTTP authentication lives under the schema module, alongside the persisted
// deployment record types that embed it. Re-exported here so downstream consumers may continue
// to refer to `restate_types::deployment::HttpAuth` via the deployment-address surface.
pub use crate::schema::deployment::{
    GoogleIdTokenAuth, GoogleIdTokenAuthError, HttpAuth, derive_audience,
};

use crate::identifiers::{DeploymentId, LambdaARN};
use crate::service_protocol::ServiceProtocolVersion;
use http::{HeaderName, HeaderValue, Uri};
use std::collections::HashMap;
use std::fmt;

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct HttpDeploymentAddress {
    pub uri: Uri,
    pub auth: Option<HttpAuth>,
}

impl HttpDeploymentAddress {
    pub fn new(uri: Uri) -> Self {
        Self { uri, auth: None }
    }

    pub fn with_auth(mut self, auth: Option<HttpAuth>) -> Self {
        self.auth = auth;
        self
    }
}

impl fmt::Display for HttpDeploymentAddress {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Display::fmt(&self.uri, f)
    }
}

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct LambdaDeploymentAddress {
    pub arn: LambdaARN,
    pub assume_role_arn: Option<String>,
}

impl LambdaDeploymentAddress {
    pub fn new(arn: LambdaARN, assume_role_arn: Option<String>) -> Self {
        Self {
            arn,
            assume_role_arn,
        }
    }
}

impl fmt::Display for LambdaDeploymentAddress {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Display::fmt(&self.arn, f)
    }
}

/// This is the representation of a deployment address
#[derive(Debug, Clone, PartialEq, derive_more::From)]
pub enum DeploymentAddress {
    Http(HttpDeploymentAddress),
    Lambda(LambdaDeploymentAddress),
}

impl fmt::Display for DeploymentAddress {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DeploymentAddress::Http(d) => fmt::Display::fmt(d, f),
            DeploymentAddress::Lambda(d) => fmt::Display::fmt(d, f),
        }
    }
}

pub type Headers = HashMap<HeaderName, HeaderValue>;

pub type Metadata = HashMap<String, String>;

pub mod metadata {
    use std::fmt;

    #[non_exhaustive]
    #[derive(Debug, Clone, PartialEq, derive_more::From)]
    pub struct MetadataKey {
        key: &'static str,
        display: &'static str,
    }

    impl MetadataKey {
        pub fn key(&self) -> &'static str {
            self.key
        }
    }

    impl fmt::Display for MetadataKey {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "{}", self.display)
        }
    }

    macro_rules! define_metadata {
        ($($const_name:ident($key:literal): $display:literal),* $(,)?) => {
            $(
                pub const $const_name: MetadataKey = MetadataKey {
                    key: $key,
                    display: $display,
                };
            )*

            impl<'a> TryFrom<&'a str> for MetadataKey {
                type Error = &'a str;

                fn try_from(value: &'a str) -> Result<Self, Self::Error> {
                    match value {
                        $(
                            $key => Ok($const_name),
                        )*
                        v => Err(v)
                    }
                }
            }
        };
    }

    define_metadata!(
        GIT_COMMIT("git.commit.sha"): "Git commit SHA",
        GITHUB_REPOSITORY("github.repository"): "Github Repository",
        GITHUB_ACTIONS_RUN_ID("github.actions.run.id"): "Github Actions Run id",
    );
}

/// Deployment which was chosen to run an invocation on.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PinnedDeployment {
    pub deployment_id: DeploymentId,
    pub service_protocol_version: ServiceProtocolVersion,
}

impl PinnedDeployment {
    pub fn new(
        deployment_id: DeploymentId,
        service_protocol_version: ServiceProtocolVersion,
    ) -> Self {
        Self {
            deployment_id,
            service_protocol_version,
        }
    }
}

/// How strictly a child invocation sticks to the deployment of its caller.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, bilrost::Enumeration,
)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub enum DeploymentAffinityPolicy {
    /// Run on the caller's deployment if it can, otherwise on the latest deployment.
    Preferred = 1,
    /// Run only on the caller's deployment. If it can't, the invocation fails.
    Required = 2,
}

/// Deployment an invocation should run on, if it isn't pinned to a deployment yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeploymentAffinity {
    pub deployment_id: DeploymentId,
    pub policy: DeploymentAffinityPolicy,
}

#[cfg(any(test, feature = "test-util"))]
mod mocks {
    use super::*;

    impl DeploymentAddress {
        pub fn mock() -> Self {
            HttpDeploymentAddress::new("http://localhost:9080".parse().unwrap()).into()
        }

        pub fn mock_uri(uri: &str) -> Self {
            HttpDeploymentAddress::new(uri.parse().unwrap()).into()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::identifiers::{ResourceId, TimestampAwareId};

    #[test]
    fn deployment_id_format() {
        let a = DeploymentId::new();
        assert!(a.timestamp().as_u64() > 0);
        let a_str = a.to_string();
        assert!(a_str.starts_with("dp_"));
        assert_eq!(a_str.len(), DeploymentId::str_encoded_len(),);
        assert_eq!(26, a_str.len());
    }

    #[test]
    fn deployment_roundtrip() {
        let a = DeploymentId::new();
        let b: DeploymentId = a.to_string().parse().unwrap();
        assert_eq!(a, b);
        assert_eq!(a.to_string(), b.to_string());
    }
}
