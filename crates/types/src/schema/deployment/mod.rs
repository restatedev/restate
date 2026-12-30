// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

pub mod http_auth;

pub use http_auth::{GoogleIdTokenAuth, GoogleIdTokenAuthError, HttpAuth, derive_audience};
use restate_encoding::RestateEncoding;

use std::collections::HashMap;
use std::fmt;
use std::fmt::{Display, Formatter};
use std::ops::RangeInclusive;
use std::str::FromStr;
use std::sync::Arc;

use crate::config::Configuration;
use crate::deployment::{
    DeploymentAddress, Headers, HttpDeploymentAddress, LambdaDeploymentAddress,
};
use crate::errors::IdDecodeError;
use crate::identifiers::{DeploymentId, LambdaARN, ServiceRevision};
use crate::schema::info::SchemaInfo;
use crate::schema::service::ServiceMetadata;
use crate::time::MillisSinceEpoch;
use bytestring::ByteString;
use http::Uri;
use http::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

#[derive(
    Debug,
    Copy,
    Clone,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    derive_more::Display,
    bilrost::Enumeration,
)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub enum ProtocolType {
    /// Request/Response
    #[display("Request/Response")]
    RequestResponse = 0,
    /// Bidirectional Stream
    #[display("Bidirectional Stream")]
    BidiStream = 1,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Deployment {
    pub id: DeploymentId,
    pub ty: DeploymentType,
    pub additional_headers: HashMap<HeaderName, HeaderValue>,
    pub supported_protocol_versions: RangeInclusive<i32>,
    /// Declared SDK during discovery
    pub sdk_version: Option<String>,
    pub created_at: MillisSinceEpoch,
    /// User provided metadata during registration
    pub metadata: HashMap<String, String>,
    /// User provided version id, unique across deployments.
    pub version_id: Option<String>,
    /// # Info
    ///
    /// List of configuration/deprecation information related to this deployment.
    pub info: Vec<SchemaInfo>,
}

impl Deployment {
    pub fn as_address(&self) -> DeploymentAddress {
        self.ty.as_address()
    }

    // address_display returns a Displayable identifier for the endpoint; for http endpoints this is a URI,
    // and for Lambda deployments its the ARN
    pub fn address_display(&self) -> impl Display + '_ {
        self.ty.address_display()
    }

    pub fn created_at(&self) -> MillisSinceEpoch {
        self.created_at
    }

    pub fn semantic_eq_with_address_and_headers(
        &self,
        other_addess: &DeploymentAddress,
        other_additional_headers: &Headers,
    ) -> bool {
        match (&self.ty, other_addess) {
            (
                DeploymentType::Http {
                    address: this_address,
                    ..
                },
                DeploymentAddress::Http(HttpDeploymentAddress {
                    uri: other_address, ..
                }),
            ) => Self::semantic_eq_http(
                this_address,
                other_address,
                &self.additional_headers,
                other_additional_headers,
            ),
            (
                DeploymentType::Lambda { arn: this_arn, .. },
                DeploymentAddress::Lambda(LambdaDeploymentAddress { arn: other_arn, .. }),
            ) => Self::semantic_eq_lambda(this_arn, other_arn),
            _ => false,
        }
    }

    pub(crate) fn semantic_eq_lambda(this_arn: &LambdaARN, other_arn: &LambdaARN) -> bool {
        this_arn == other_arn
    }

    pub(crate) fn semantic_eq_http(
        this_address: &Uri,
        other_address: &Uri,
        this_additional_headers: &Headers,
        other_additional_headers: &Headers,
    ) -> bool {
        let deployment_routing_headers = &Configuration::pinned().admin.deployment_routing_headers;

        this_address.scheme() == other_address.scheme()
            && this_address.authority().expect("Must have authority")
                == other_address.authority().expect("Must have authority")
            && this_address.path() == other_address.path()
            && this_address.query() == other_address.query()
            && deployment_routing_headers.iter().all(|routing_header_key| {
                this_additional_headers.get(routing_header_key)
                    == other_additional_headers.get(routing_header_key)
            })
    }
}

/// Lambda compression
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, bilrost::Enumeration)]
#[cfg_attr(feature = "utoipa-schema", derive(utoipa::ToSchema))]
pub enum EndpointLambdaCompression {
    Zstd = 0,
}

impl EndpointLambdaCompression {
    pub fn http_name(&self) -> &'static str {
        match self {
            EndpointLambdaCompression::Zstd => "zstd",
        }
    }
}

// TODO this type is serde because it represents how data is stored in the schema registry
//  re-evaluate whether we should use another ad-hoc data structure for storage representation after schema v2 migration.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, bilrost::Oneof)]
#[serde(from = "serde_hacks::DeploymentType")]
pub enum DeploymentType {
    #[bilrost(tag = 2, message)]
    Http {
        #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
        #[bilrost(tag = 1, encoding(RestateEncoding))]
        address: Uri,
        #[bilrost(tag = 2)]
        protocol_type: ProtocolType,
        #[serde(with = "serde_with::As::<restate_serde_util::VersionSerde>")]
        #[bilrost(tag = 3, encoding(RestateEncoding))]
        http_version: http::Version,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[bilrost(oneof(4))]
        auth: Option<HttpAuth>,
    },
    #[bilrost(tag = 3, message)]
    Lambda {
        #[bilrost(tag = 1)]
        arn: LambdaARN,
        #[bilrost(tag = 2)]
        assume_role_arn: Option<ByteString>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[bilrost(tag = 3)]
        compression: Option<EndpointLambdaCompression>,
    },
}

impl DeploymentType {
    // address_display returns a Displayable identifier for the endpoint; for http endpoints this is a URI,
    // and for Lambda deployments its the ARN
    pub fn address_display(&self) -> impl Display + '_ {
        struct Wrapper<'a>(&'a DeploymentType);
        impl Display for Wrapper<'_> {
            fn fmt(&self, f: &mut Formatter) -> fmt::Result {
                match self {
                    Wrapper(DeploymentType::Http { address, .. }) => address.fmt(f),
                    Wrapper(DeploymentType::Lambda { arn, .. }) => arn.fmt(f),
                }
            }
        }
        Wrapper(self)
    }

    pub fn as_address(&self) -> DeploymentAddress {
        match self {
            DeploymentType::Http { address, auth, .. } => {
                HttpDeploymentAddress::new(address.clone())
                    .with_auth(auth.clone())
                    .into()
            }
            DeploymentType::Lambda {
                arn,
                assume_role_arn,
                ..
            } => LambdaDeploymentAddress::new(arn.clone(), assume_role_arn.clone().map(Into::into))
                .into(),
        }
    }

    pub fn backfill_http_version(protocol_type: ProtocolType) -> http::Version {
        match protocol_type {
            ProtocolType::BidiStream => http::Version::HTTP_2,
            ProtocolType::RequestResponse => http::Version::HTTP_11,
        }
    }

    pub fn protocol_type(&self) -> ProtocolType {
        match self {
            DeploymentType::Http { protocol_type, .. } => *protocol_type,
            DeploymentType::Lambda { .. } => ProtocolType::RequestResponse,
        }
    }

    pub const fn as_static_str(&self) -> &'static str {
        match self {
            DeploymentType::Http {
                protocol_type: ProtocolType::BidiStream,
                ..
            } => "Http/bidi-stream",
            DeploymentType::Http {
                protocol_type: ProtocolType::RequestResponse,
                ..
            } => "Http/request-response",
            DeploymentType::Lambda { .. } => "Lambda",
        }
    }
}

/// Prefix of the string form of a [`DeploymentId`]. Deployment version ids can't start with it,
/// so that a string always identifies a deployment unambiguously.
pub const DEPLOYMENT_ID_PREFIX: &str = "dp_";

/// Maximum length of a deployment version id.
pub const MAX_DEPLOYMENT_VERSION_ID_LEN: usize = 100;

/// Checks a user provided deployment version id: 1 to [`MAX_DEPLOYMENT_VERSION_ID_LEN`] ASCII
/// letters, digits, `.`, `_` or `-`, with at least one letter or digit, not starting with
/// [`DEPLOYMENT_ID_PREFIX`].
///
/// These are URL unreserved characters, so a version id is the same in a URL path or query
/// without escaping. Requiring a letter or digit excludes `.` and `..`, which clients drop from
/// URL paths.
pub fn is_valid_deployment_version_id(version_id: &str) -> bool {
    (1..=MAX_DEPLOYMENT_VERSION_ID_LEN).contains(&version_id.len())
        && !version_id.starts_with(DEPLOYMENT_ID_PREFIX)
        && version_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        && version_id.bytes().any(|b| b.is_ascii_alphanumeric())
}

/// A deployment, by deployment id or by deployment version id. Parsing tells them apart by the
/// [`DEPLOYMENT_ID_PREFIX`], which version ids can't start with.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, serde_with::SerializeDisplay, serde_with::DeserializeFromStr,
)]
pub enum DeploymentIdOrVersionId {
    Id(DeploymentId),
    /// A version id, valid as per [`is_valid_deployment_version_id`].
    VersionId(String),
}

#[derive(Debug, thiserror::Error)]
pub enum InvalidDeploymentIdOrVersionId {
    #[error("invalid deployment id: {0}")]
    Id(#[from] IdDecodeError),
    #[error(
        "invalid deployment version id '{0}': it must be 1 to {max} ASCII letters, digits, '.', '_' \
         or '-', with at least one letter or digit",
        max = MAX_DEPLOYMENT_VERSION_ID_LEN
    )]
    VersionId(String),
}

impl FromStr for DeploymentIdOrVersionId {
    type Err = InvalidDeploymentIdOrVersionId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.starts_with(DEPLOYMENT_ID_PREFIX) {
            Ok(Self::Id(s.parse()?))
        } else if is_valid_deployment_version_id(s) {
            Ok(Self::VersionId(s.to_owned()))
        } else {
            Err(InvalidDeploymentIdOrVersionId::VersionId(s.to_owned()))
        }
    }
}

impl Display for DeploymentIdOrVersionId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(id) => Display::fmt(id, f),
            Self::VersionId(version_id) => f.write_str(version_id),
        }
    }
}

impl From<DeploymentId> for DeploymentIdOrVersionId {
    fn from(id: DeploymentId) -> Self {
        Self::Id(id)
    }
}

pub trait DeploymentResolver {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment>;

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)>;

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment>;

    fn get_deployment_if_has_handler(
        &self,
        deployment_id: &DeploymentId,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<Deployment>;

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)>;

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)>;

    /// Resolves a deployment id or a deployment version id to the id of an existing deployment.
    fn resolve_deployment_id(&self, deployment: &DeploymentIdOrVersionId) -> Option<DeploymentId>;
}

impl<T: DeploymentResolver> DeploymentResolver for &T {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        (**self).resolve_latest_deployment_for_service(service_name)
    }

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        (**self).find_deployment(deployment_address, additional_headers)
    }

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
        (**self).get_deployment(deployment_id)
    }

    fn get_deployment_if_has_handler(
        &self,
        deployment_id: &DeploymentId,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        (**self).get_deployment_if_has_handler(deployment_id, service_name, handler_name)
    }

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        (**self).get_deployment_and_services(deployment_id)
    }

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        (**self).get_deployments()
    }

    fn resolve_deployment_id(&self, deployment: &DeploymentIdOrVersionId) -> Option<DeploymentId> {
        (**self).resolve_deployment_id(deployment)
    }
}

impl<T: DeploymentResolver> DeploymentResolver for Arc<T> {
    fn resolve_latest_deployment_for_service(
        &self,
        service_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        (**self).resolve_latest_deployment_for_service(service_name)
    }

    fn find_deployment(
        &self,
        deployment_address: &DeploymentAddress,
        additional_headers: &Headers,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        (**self).find_deployment(deployment_address, additional_headers)
    }

    fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
        (**self).get_deployment(deployment_id)
    }

    fn get_deployment_if_has_handler(
        &self,
        deployment_id: &DeploymentId,
        service_name: impl AsRef<str>,
        handler_name: impl AsRef<str>,
    ) -> Option<Deployment> {
        (**self).get_deployment_if_has_handler(deployment_id, service_name, handler_name)
    }

    fn get_deployment_and_services(
        &self,
        deployment_id: &DeploymentId,
    ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
        (**self).get_deployment_and_services(deployment_id)
    }

    fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
        (**self).get_deployments()
    }

    fn resolve_deployment_id(&self, deployment: &DeploymentIdOrVersionId) -> Option<DeploymentId> {
        (**self).resolve_deployment_id(deployment)
    }
}

mod serde_hacks {
    use super::*;

    #[derive(serde::Deserialize)]
    pub(super) enum DeploymentType {
        Http {
            #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
            address: Uri,
            protocol_type: ProtocolType,
            #[serde(
                default,
                with = "serde_with::As::<Option<restate_serde_util::VersionSerde>>"
            )]
            // this field did not used to be stored, so we must consider it optional when deserialising
            http_version: Option<http::Version>,
            // older records don't have this field, treat missing as None
            #[serde(default)]
            auth: Option<HttpAuth>,
        },
        Lambda {
            arn: LambdaARN,
            assume_role_arn: Option<ByteString>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            compression: Option<EndpointLambdaCompression>,
        },
    }

    impl From<DeploymentType> for super::DeploymentType {
        fn from(value: DeploymentType) -> Self {
            match value {
                DeploymentType::Http {
                    address,
                    protocol_type,
                    http_version,
                    auth,
                } => Self::Http {
                    address,
                    protocol_type,
                    http_version: match http_version {
                        Some(v) => v,
                        None => Self::backfill_http_version(protocol_type),
                    },
                    auth,
                },
                DeploymentType::Lambda {
                    arn,
                    assume_role_arn,
                    compression,
                } => Self::Lambda {
                    arn,
                    assume_role_arn,
                    compression,
                },
            }
        }
    }
}

#[cfg(test)]
mod deployment_id_or_version_id_tests {
    use googletest::prelude::{anything, assert_that, eq, err, ok};

    use super::*;

    #[test]
    fn deployment_id_parses_as_id() {
        let id = DeploymentId::new();

        assert_that!(
            id.to_string().parse::<DeploymentIdOrVersionId>(),
            ok(eq(DeploymentIdOrVersionId::Id(id)))
        );
    }

    #[test]
    fn version_id_parses_as_version_id() {
        assert_that!(
            "greeter-1.2.3".parse::<DeploymentIdOrVersionId>(),
            ok(eq(DeploymentIdOrVersionId::VersionId(
                "greeter-1.2.3".to_owned()
            )))
        );
    }

    #[test]
    fn version_id_length_is_limited() {
        assert_that!(
            "a".repeat(MAX_DEPLOYMENT_VERSION_ID_LEN)
                .parse::<DeploymentIdOrVersionId>(),
            ok(anything())
        );
        assert_that!(
            "a".repeat(MAX_DEPLOYMENT_VERSION_ID_LEN + 1)
                .parse::<DeploymentIdOrVersionId>(),
            err(anything())
        );
    }

    #[test]
    fn invalid_version_id_is_rejected() {
        assert_that!(
            "greeter v1".parse::<DeploymentIdOrVersionId>(),
            err(anything())
        );
    }

    #[test]
    fn dot_segment_version_id_is_rejected() {
        assert_that!("..".parse::<DeploymentIdOrVersionId>(), err(anything()));
    }

    #[test]
    fn version_id_that_is_not_url_safe_is_rejected() {
        assert_that!(
            "greeter+build1".parse::<DeploymentIdOrVersionId>(),
            err(anything())
        );
    }

    #[test]
    fn invalid_deployment_id_is_rejected() {
        assert_that!(
            "dp_greeter".parse::<DeploymentIdOrVersionId>(),
            err(anything())
        );
    }
}

#[cfg(test)]
mod serde_tests {
    use crate::{identifiers::LambdaARN, storage::StorageCodec};
    use bytestring::ByteString;
    use http::Uri;

    use super::{DeploymentType, EndpointLambdaCompression, ProtocolType};

    #[derive(serde::Serialize, serde::Deserialize)]
    enum OldDeploymentType {
        Http {
            #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
            address: Uri,
            protocol_type: ProtocolType,
        },
        Lambda {
            arn: LambdaARN,
            assume_role_arn: Option<ByteString>,
        },
    }

    crate::flexbuffers_storage_encode_decode!(OldDeploymentType);
    crate::flexbuffers_storage_encode_decode!(DeploymentType);

    // Records persisted with an intermediate shape (post-http_version,
    // pre-auth) must deserialise with auth defaulted to None.
    #[derive(serde::Serialize, serde::Deserialize)]
    enum PreAuthDeploymentType {
        Http {
            #[serde(with = "serde_with::As::<serde_with::DisplayFromStr>")]
            address: Uri,
            protocol_type: ProtocolType,
            #[serde(with = "serde_with::As::<restate_serde_util::VersionSerde>")]
            http_version: http::Version,
        },
        Lambda {
            arn: LambdaARN,
            assume_role_arn: Option<ByteString>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            compression: Option<EndpointLambdaCompression>,
        },
    }

    crate::flexbuffers_storage_encode_decode!(PreAuthDeploymentType);

    #[test]
    fn can_deserialise_without_auth_field() {
        let mut buf = bytes::BytesMut::default();
        StorageCodec::encode(
            &PreAuthDeploymentType::Http {
                address: Uri::from_static("https://svc.example.com"),
                protocol_type: ProtocolType::BidiStream,
                http_version: http::Version::HTTP_2,
            },
            &mut buf,
        )
        .unwrap();
        let dt: DeploymentType = StorageCodec::decode(&mut buf).unwrap();
        assert_eq!(
            DeploymentType::Http {
                address: Uri::from_static("https://svc.example.com"),
                protocol_type: ProtocolType::BidiStream,
                http_version: http::Version::HTTP_2,
                auth: None,
            },
            dt
        );
    }

    #[test]
    fn auth_field_round_trips() {
        use crate::schema::deployment::{GoogleIdTokenAuth, HttpAuth};

        let original = DeploymentType::Http {
            address: Uri::from_static("https://svc.example.com"),
            protocol_type: ProtocolType::BidiStream,
            http_version: http::Version::HTTP_2,
            auth: Some(HttpAuth::GoogleIdToken(
                GoogleIdTokenAuth::new(
                    ByteString::from_static("https://svc.example.com"),
                    Some(ByteString::from_static(
                        "caller@proj.iam.gserviceaccount.com",
                    )),
                    None,
                )
                .unwrap(),
            )),
        };
        let mut buf = bytes::BytesMut::default();
        StorageCodec::encode(&original, &mut buf).unwrap();
        let decoded: DeploymentType = StorageCodec::decode(&mut buf).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    fn can_deserialise_without_http_version() {
        let mut buf = bytes::BytesMut::default();
        StorageCodec::encode(
            &OldDeploymentType::Http {
                address: Uri::from_static("google.com"),
                protocol_type: ProtocolType::BidiStream,
            },
            &mut buf,
        )
        .unwrap();
        let dt: DeploymentType = StorageCodec::decode(&mut buf).unwrap();
        assert_eq!(
            DeploymentType::Http {
                address: Uri::from_static("google.com"),
                protocol_type: ProtocolType::BidiStream,
                http_version: http::Version::HTTP_2,
                auth: None,
            },
            dt
        );

        let mut buf = bytes::BytesMut::default();
        StorageCodec::encode(
            &OldDeploymentType::Http {
                address: Uri::from_static("google.com"),
                protocol_type: ProtocolType::RequestResponse,
            },
            &mut buf,
        )
        .unwrap();
        let dt: DeploymentType = StorageCodec::decode(&mut buf).unwrap();
        assert_eq!(
            DeploymentType::Http {
                address: Uri::from_static("google.com"),
                protocol_type: ProtocolType::RequestResponse,
                http_version: http::Version::HTTP_11,
                auth: None,
            },
            dt
        );
    }
}

#[cfg(feature = "test-util")]
pub mod test_util {
    use super::*;

    use crate::service_protocol::MAX_SERVICE_PROTOCOL_VERSION_VALUE;
    use std::collections::HashMap;

    impl Deployment {
        pub fn mock() -> Deployment {
            let id = "dp_15VqmTOnXH3Vv2pl5HOG7UB"
                .parse()
                .expect("valid stable deployment id");
            Deployment {
                id,
                ty: DeploymentType::Http {
                    address: "http://localhost:9080".parse().unwrap(),
                    protocol_type: ProtocolType::BidiStream,
                    http_version: http::Version::HTTP_2,
                    auth: None,
                },
                supported_protocol_versions: 1..=MAX_SERVICE_PROTOCOL_VERSION_VALUE,
                sdk_version: None,
                created_at: MillisSinceEpoch::now(),
                metadata: Default::default(),
                additional_headers: Default::default(),
                version_id: None,
                info: vec![],
            }
        }

        pub fn mock_with_uri(uri: &str) -> Deployment {
            let id = "dp_15VqmTOnXH3Vv2pl5HOG7UB"
                .parse()
                .expect("valid stable deployment id");
            Deployment {
                id,
                ty: DeploymentType::Http {
                    address: uri.parse().unwrap(),
                    protocol_type: ProtocolType::BidiStream,
                    http_version: http::Version::HTTP_2,
                    auth: None,
                },
                supported_protocol_versions: 1..=MAX_SERVICE_PROTOCOL_VERSION_VALUE,
                sdk_version: None,
                created_at: MillisSinceEpoch::now(),
                metadata: Default::default(),
                additional_headers: Default::default(),
                version_id: None,
                info: vec![],
            }
        }
    }

    #[derive(Default, Clone, Debug)]
    pub struct MockDeploymentMetadataRegistry {
        pub deployments: HashMap<DeploymentId, Deployment>,
        pub latest_deployment: HashMap<String, DeploymentId>,
    }

    impl MockDeploymentMetadataRegistry {
        pub fn mock_deployment(&mut self, deployment: Deployment) {
            self.deployments.insert(deployment.id, deployment);
        }

        pub fn mock_latest_service(&mut self, service: &str, deployment_id: DeploymentId) {
            self.latest_deployment.insert(service.into(), deployment_id);
        }
    }

    impl DeploymentResolver for MockDeploymentMetadataRegistry {
        fn resolve_latest_deployment_for_service(
            &self,
            service_name: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.latest_deployment
                .get(service_name.as_ref())
                .and_then(|deployment_id| self.get_deployment(deployment_id))
        }

        fn find_deployment(
            &self,
            deployment_address: &DeploymentAddress,
            additional_headers: &Headers,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.deployments
                .iter()
                .find(|(_, d)| {
                    d.semantic_eq_with_address_and_headers(deployment_address, additional_headers)
                })
                .and_then(|(dp_id, _)| self.get_deployment_and_services(dp_id))
        }

        fn get_deployment(&self, deployment_id: &DeploymentId) -> Option<Deployment> {
            self.deployments.get(deployment_id).cloned()
        }

        /// The mock doesn't track which services a deployment hosts.
        fn get_deployment_if_has_handler(
            &self,
            deployment_id: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<Deployment> {
            self.get_deployment(deployment_id)
        }

        fn get_deployment_and_services(
            &self,
            deployment_id: &DeploymentId,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            self.deployments
                .get(deployment_id)
                .cloned()
                .map(|deployment| (deployment, vec![]))
        }

        fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
            self.deployments
                .values()
                .map(|deployment| (deployment.clone(), vec![]))
                .collect()
        }

        fn resolve_deployment_id(
            &self,
            deployment: &DeploymentIdOrVersionId,
        ) -> Option<DeploymentId> {
            match deployment {
                DeploymentIdOrVersionId::Id(id) => self.deployments.contains_key(id).then_some(*id),
                DeploymentIdOrVersionId::VersionId(version_id) => self
                    .deployments
                    .values()
                    .find(|deployment| deployment.version_id.as_ref() == Some(version_id))
                    .map(|deployment| deployment.id),
            }
        }
    }

    impl DeploymentResolver for () {
        fn resolve_latest_deployment_for_service(&self, _: impl AsRef<str>) -> Option<Deployment> {
            None
        }

        fn find_deployment(
            &self,
            _: &DeploymentAddress,
            _: &Headers,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            None
        }

        fn get_deployment(&self, _: &DeploymentId) -> Option<Deployment> {
            None
        }

        fn get_deployment_if_has_handler(
            &self,
            _: &DeploymentId,
            _: impl AsRef<str>,
            _: impl AsRef<str>,
        ) -> Option<Deployment> {
            None
        }

        fn get_deployment_and_services(
            &self,
            _: &DeploymentId,
        ) -> Option<(Deployment, Vec<ServiceMetadata>)> {
            None
        }

        fn get_deployments(&self) -> Vec<(Deployment, Vec<(String, ServiceRevision)>)> {
            vec![]
        }

        fn resolve_deployment_id(&self, _: &DeploymentIdOrVersionId) -> Option<DeploymentId> {
            None
        }
    }
}

#[cfg(test)]
mod semantic_eq_http_tests {
    use super::*;
    use crate::config::{Configuration, set_current_config};
    use http::Uri;
    use std::collections::HashMap;

    fn reset_routing_headers() {
        let mut config = Configuration::default();
        config.admin.deployment_routing_headers = vec![];
        set_current_config(config);
    }

    fn empty_headers() -> HashMap<HeaderName, HeaderValue> {
        HashMap::new()
    }

    #[test]
    fn scheme_difference_is_not_equal() {
        reset_routing_headers();
        assert!(!Deployment::semantic_eq_http(
            &Uri::from_static("http://127.0.0.1:9080/"),
            &Uri::from_static("https://127.0.0.1:9080/"),
            &empty_headers(),
            &empty_headers(),
        ));
    }

    #[test]
    fn query_difference_is_not_equal() {
        reset_routing_headers();
        // different query values
        assert!(!Deployment::semantic_eq_http(
            &Uri::from_static("http://host.example/?token=one"),
            &Uri::from_static("http://host.example/?token=two"),
            &empty_headers(),
            &empty_headers(),
        ));
        // query present vs absent
        assert!(!Deployment::semantic_eq_http(
            &Uri::from_static("http://host.example/?token=one"),
            &Uri::from_static("http://host.example/"),
            &empty_headers(),
            &empty_headers(),
        ));
    }

    #[test]
    fn case_variant_scheme_and_matching_rest_is_equal() {
        reset_routing_headers();
        // http::Uri normalises scheme to lowercase, so HTTP == http
        assert!(Deployment::semantic_eq_http(
            &Uri::from_static("HTTP://host.example/svc"),
            &Uri::from_static("http://host.example/svc"),
            &empty_headers(),
            &empty_headers(),
        ));
        // identical URI with identical query is still equal
        assert!(Deployment::semantic_eq_http(
            &Uri::from_static("http://host.example/svc?v=1"),
            &Uri::from_static("http://host.example/svc?v=1"),
            &empty_headers(),
            &empty_headers(),
        ));
    }

    #[test]
    fn routing_header_invariants_preserved() {
        // When a routing header is configured, differing routing-header values still break equality
        let mut config = Configuration::default();
        config.admin.deployment_routing_headers = vec![HeaderName::from_static("x-routing")];
        set_current_config(config);
        let h1: HashMap<HeaderName, HeaderValue> = [(
            HeaderName::from_static("x-routing"),
            HeaderValue::from_static("a"),
        )]
        .into();
        let h2: HashMap<HeaderName, HeaderValue> = [(
            HeaderName::from_static("x-routing"),
            HeaderValue::from_static("b"),
        )]
        .into();
        assert!(!Deployment::semantic_eq_http(
            &Uri::from_static("http://host.example/svc"),
            &Uri::from_static("http://host.example/svc"),
            &h1,
            &h2,
        ));
        // same routing header, same scheme/authority/path/query -> equal
        assert!(Deployment::semantic_eq_http(
            &Uri::from_static("http://host.example/svc"),
            &Uri::from_static("http://host.example/svc"),
            &h1,
            &h1,
        ));
    }
}
