// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::*;

use crate::Versioned;
use crate::endpoint_manifest;
use crate::schema::registry::mocks::mock_arc_schema;
use restate_test_util::assert_eq;
use test_log::test;

const GREETER_SERVICE_NAME: &str = "greeter.Greeter";
const GREET_HANDLER_NAME: &str = "greet";

fn greeter_service_greet_handler() -> endpoint_manifest::Handler {
    endpoint_manifest::Handler {
        abort_timeout: None,
        documentation: None,
        idempotency_retention: None,
        name: GREET_HANDLER_NAME.parse().unwrap(),
        ty: None,
        input: None,
        output: None,
        retry_policy_exponentiation_factor: None,
        retry_policy_initial_interval: None,
        retry_policy_max_attempts: None,
        retry_policy_max_interval: None,
        metadata: Default::default(),
        inactivity_timeout: None,
        journal_retention: None,
        workflow_completion_retention: None,
        enable_lazy_state: None,
        eager_state_keys_whitelist: vec![],
        ingress_private: None,
        preemptable: None,
        retry_policy_on_max_attempts: None,
    }
}

fn greeter_service() -> endpoint_manifest::Service {
    endpoint_manifest::Service {
        abort_timeout: None,
        documentation: None,
        ingress_private: None,
        preemptable: None,
        ty: endpoint_manifest::ServiceType::Service,
        name: GREETER_SERVICE_NAME.parse().unwrap(),
        retry_policy_exponentiation_factor: None,
        retry_policy_initial_interval: None,
        retry_policy_max_attempts: None,
        retry_policy_max_interval: None,
        handlers: vec![greeter_service_greet_handler()],
        idempotency_retention: None,
        inactivity_timeout: None,
        journal_retention: None,
        metadata: Default::default(),
        enable_lazy_state: None,
        eager_state_keys_whitelist: vec![],
        retry_policy_on_max_attempts: None,
    }
}

#[test(tokio::test)]
pub async fn register_deployment_lambda() {
    let schema_metadata = mock_arc_schema();
    let schema_registry = SchemaRegistry::new(
        schema_metadata.clone(),
        DiscoveryResponse {
            deployment_type_parameters: DeploymentConnectionParameters::Lambda {
                compression: None,
            },
            ..DiscoveryResponse::mock(vec![greeter_service()])
        },
        (),
    );

    let arn_1: LambdaARN = "arn:aws:lambda:region:account:function:lambda-function:1"
        .parse()
        .unwrap();
    let register_deployment_request_1 = RegisterDeploymentRequest {
        deployment_address: DeploymentAddress::Lambda(LambdaDeploymentAddress::new(
            arn_1.clone(),
            None,
        )),
        additional_headers: Default::default(),
        metadata: Default::default(),
        use_http_11: false,
        allow_breaking: AllowBreakingChanges::No,
        overwrite: Overwrite::No,
        apply_mode: ApplyMode::Apply,
        tag: None,
    };

    // Let's register first time.
    let (add_deployment_result, deployment_1, _) = schema_registry
        .register_deployment(register_deployment_request_1.clone())
        .await
        .unwrap();
    assert_eq!(add_deployment_result, AddDeploymentResult::Created);
    assert_eq!(
        deployment_1.ty.as_address(),
        LambdaDeploymentAddress::new(arn_1.clone(), None).into()
    );
    schema_metadata
        .get()
        .assert_service_revision(GREETER_SERVICE_NAME, 1);

    // Let's register the second time, should be unchanged and id should be the same
    let (add_deployment_result, expected_deployment_1, _) = schema_registry
        .register_deployment(register_deployment_request_1)
        .await
        .unwrap();
    assert_eq!(add_deployment_result, AddDeploymentResult::Unchanged);
    assert_eq!(deployment_1.id, expected_deployment_1.id);
    schema_metadata
        .get()
        .assert_service_revision(GREETER_SERVICE_NAME, 1);

    // Let's register the third time with a new ARN, that's a new lambda
    let arn_2: LambdaARN = "arn:aws:lambda:region:account:function:lambda-function:2"
        .parse()
        .unwrap();
    let register_deployment_request_2 = RegisterDeploymentRequest {
        deployment_address: DeploymentAddress::Lambda(LambdaDeploymentAddress::new(
            arn_2.clone(),
            None,
        )),
        additional_headers: Default::default(),
        metadata: Default::default(),
        use_http_11: false,
        allow_breaking: AllowBreakingChanges::No,
        overwrite: Overwrite::No,
        apply_mode: ApplyMode::Apply,
        tag: None,
    };
    let (add_deployment_result, deployment_2, _) = schema_registry
        .register_deployment(register_deployment_request_2.clone())
        .await
        .unwrap();
    assert_eq!(add_deployment_result, AddDeploymentResult::Created);
    assert_eq!(
        deployment_2.ty.as_address(),
        LambdaDeploymentAddress::new(arn_2.clone(), None).into()
    );
    assert_ne!(deployment_2.id, deployment_1.id);
    schema_metadata
        .get()
        .assert_service_revision(GREETER_SERVICE_NAME, 2);

    // Test force with Lambda ARN
    let (add_deployment_result, expected_deployment_2, _) = schema_registry
        .register_deployment(RegisterDeploymentRequest {
            // Overwrite!
            overwrite: Overwrite::Yes,
            ..register_deployment_request_2
        })
        .await
        .unwrap();
    assert_eq!(add_deployment_result, AddDeploymentResult::Overwritten);
    assert_eq!(deployment_2.id, expected_deployment_2.id);
    schema_metadata
        .get()
        .assert_service_revision(GREETER_SERVICE_NAME, 3);
}

#[test(tokio::test)]
pub async fn deployment_tags_and_safe_deletion() {
    let schema_metadata = mock_arc_schema();
    let schema_registry = SchemaRegistry::new(
        schema_metadata.clone(),
        DiscoveryResponse::mock(vec![greeter_service()]),
        (),
    );
    let register = |tag: Option<&str>| RegisterDeploymentRequest {
        deployment_address: DeploymentAddress::mock_uri("http://localhost:9080"),
        additional_headers: Default::default(),
        metadata: Default::default(),
        use_http_11: false,
        allow_breaking: AllowBreakingChanges::No,
        overwrite: Overwrite::No,
        apply_mode: ApplyMode::Apply,
        tag: tag.map(str::to_owned),
    };

    let (result, deployment, _) = schema_registry
        .register_deployment(register(None))
        .await
        .unwrap();
    assert_eq!(result, AddDeploymentResult::Created);

    // Registering the deployment again with a tag tags it, without discovering it again.
    let (result, same, _) = schema_registry
        .register_deployment(register(Some("rc")))
        .await
        .unwrap();
    assert_eq!(
        (result, same.id),
        (AddDeploymentResult::Tagged, deployment.id)
    );
    let version = schema_metadata.get().version();
    let (result, _, _) = schema_registry
        .register_deployment(register(Some("rc")))
        .await
        .unwrap();
    assert_eq!(result, AddDeploymentResult::Unchanged);
    assert_eq!(schema_metadata.get().version(), version);

    // An active deployment isn't removed safely, not even once the tag is gone ...
    schema_registry
        .untag_deployment(deployment.id, "rc".to_owned())
        .await
        .unwrap();
    assert_eq!(
        schema_registry.get_deployment_routing(deployment.id),
        DeploymentRouting {
            default: true,
            ..Default::default()
        }
    );
    let checked = |schema_registry: &SchemaRegistry<_, _, _>| {
        HashMap::from([(
            deployment.id,
            schema_registry
                .get_deployment_routing(deployment.id)
                .unrouted_since(),
        )])
    };
    let err = schema_registry
        .delete_deployment(
            deployment.id,
            RemoveDeployments::Inactive(&checked(&schema_registry)),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::CONFLICT);

    // ... but once drained.
    schema_registry
        .drain_deployment(deployment.id)
        .await
        .unwrap();
    assert!(
        schema_registry
            .get_deployment_routing(deployment.id)
            .drained_at
            .is_some()
    );
    schema_registry
        .delete_deployment(
            deployment.id,
            RemoveDeployments::Inactive(&checked(&schema_registry)),
        )
        .await
        .unwrap();

    let err = schema_registry
        .tag_deployment(deployment.id, "rc".to_owned())
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::NOT_FOUND);
}

#[test(tokio::test)]
pub async fn delete_deployments() {
    let schema_metadata = mock_arc_schema();
    let schema_registry = SchemaRegistry::new(
        schema_metadata.clone(),
        DiscoveryResponse {
            deployment_type_parameters: DeploymentConnectionParameters::Lambda {
                compression: None,
            },
            ..DiscoveryResponse::mock(vec![greeter_service()])
        },
        (),
    );

    let mut deployment_ids = vec![];
    for arn in [
        "arn:aws:lambda:region:account:function:lambda-function:1",
        "arn:aws:lambda:region:account:function:lambda-function:2",
        "arn:aws:lambda:region:account:function:lambda-function:3",
    ] {
        let (_, deployment, _) = schema_registry
            .register_deployment(RegisterDeploymentRequest {
                deployment_address: DeploymentAddress::Lambda(LambdaDeploymentAddress::new(
                    arn.parse().unwrap(),
                    None,
                )),
                additional_headers: Default::default(),
                metadata: Default::default(),
                use_http_11: false,
                allow_breaking: AllowBreakingChanges::No,
                overwrite: Overwrite::No,
                apply_mode: ApplyMode::Apply,
                tag: None,
            })
            .await
            .unwrap();
        deployment_ids.push(deployment.id);
    }
    let [deployment_1, deployment_2, deployment_3] = deployment_ids[..] else {
        unreachable!()
    };
    let version = schema_metadata.get().version();

    // No ids, or only unknown ids: nothing is written.
    assert_eq!(
        schema_registry
            .delete_deployments(vec![], RemoveDeployments::Any)
            .await
            .unwrap(),
        DeleteDeploymentsResult::default()
    );
    let unknown = DeploymentId::new();
    assert_eq!(
        schema_registry
            .delete_deployments(vec![unknown, unknown], RemoveDeployments::Any)
            .await
            .unwrap(),
        DeleteDeploymentsResult {
            not_found: vec![unknown],
            ..Default::default()
        }
    );
    assert_eq!(schema_metadata.get().version(), version);

    // The existing deployments are deleted in one schema update, and duplicates are ignored.
    assert_eq!(
        schema_registry
            .delete_deployments(
                vec![deployment_1, unknown, deployment_2, deployment_1],
                RemoveDeployments::Any
            )
            .await
            .unwrap(),
        DeleteDeploymentsResult {
            deleted: vec![deployment_1, deployment_2],
            not_found: vec![unknown],
            ..Default::default()
        }
    );
    let schema = schema_metadata.get();
    assert_eq!(schema.version(), version.next());
    assert!(schema.get_deployment(&deployment_1).is_none());
    assert!(schema.get_deployment(&deployment_2).is_none());
    schema.assert_service_revision(GREETER_SERVICE_NAME, 3);

    // Deleting a single unknown deployment fails.
    let err = schema_registry
        .delete_deployment(deployment_1, RemoveDeployments::Any)
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::NOT_FOUND);
    schema_registry
        .delete_deployment(deployment_3, RemoveDeployments::Any)
        .await
        .unwrap();
    assert!(
        schema_metadata
            .get()
            .resolve_latest_service(GREETER_SERVICE_NAME)
            .is_none()
    );
}

#[cfg(test)]
mod http_auth_validation_tests {
    use super::super::{HttpAuthValidationError, effective_http_patch_inputs, validate_http_auth};
    use crate::deployment::Headers;
    use http::{HeaderName, HeaderValue, Uri};

    fn assert_invalid_field(result: Result<(), HttpAuthValidationError>, expected_field: &str) {
        match result {
            Err(err) => assert_eq!(err.field, expected_field),
            Ok(()) => panic!("expected InvalidField({expected_field}), got Ok"),
        }
    }

    #[test]
    fn rejects_non_https_public_host_unless_insecure_transport_allowed() {
        let uri: Uri = "http://example.com/".parse().unwrap();
        assert_invalid_field(validate_http_auth(&uri, None, false), "auth");
        validate_http_auth(&uri, None, true).expect("opt-in accepts a non-https public host");

        let mut headers: Headers = Headers::new();
        headers.insert(
            HeaderName::from_static("x-serverless-authorization"),
            HeaderValue::from_static("Bearer y"),
        );
        assert_invalid_field(
            validate_http_auth(&uri, Some(&headers), true),
            "additional_headers",
        );
    }

    #[test]
    fn accepts_https_public_host() {
        let uri: Uri = "https://svc.example.com/".parse().unwrap();
        validate_http_auth(&uri, None, false).expect("https public host accepted");
    }

    #[test]
    fn accepts_non_https_loopback() {
        for host in ["localhost", "127.0.0.1", "[::1]", "10.0.0.1", "[fc00::1]"] {
            let uri: Uri = format!("http://{host}/").parse().unwrap();
            validate_http_auth(&uri, None, false)
                .unwrap_or_else(|e| panic!("expected accept for {host}, got {e:?}"));
        }
    }

    #[test]
    fn rejects_x_serverless_authorization_header() {
        let uri: Uri = "https://svc.example.com/".parse().unwrap();
        let mut headers: Headers = Headers::new();
        headers.insert(
            HeaderName::from_static("x-serverless-authorization"),
            HeaderValue::from_static("Bearer y"),
        );

        assert_invalid_field(
            validate_http_auth(&uri, Some(&headers), false),
            "additional_headers",
        );
    }

    #[test]
    fn rejects_x_serverless_authorization_alongside_authorization() {
        let uri: Uri = "https://svc.example.com/".parse().unwrap();
        let mut headers: Headers = Headers::new();
        headers.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_static("Bearer x"),
        );
        headers.insert(
            HeaderName::from_static("x-serverless-authorization"),
            HeaderValue::from_static("Bearer y"),
        );

        assert_invalid_field(
            validate_http_auth(&uri, Some(&headers), false),
            "additional_headers",
        );
    }

    #[test]
    fn accepts_single_authorization_header() {
        let uri: Uri = "https://svc.example.com/".parse().unwrap();
        let mut headers: Headers = Headers::new();
        headers.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_static("Bearer x"),
        );

        validate_http_auth(&uri, Some(&headers), false)
            .expect("single Authorization header is allowed");
    }

    #[test]
    fn patch_validation_rejects_http_uri_change_when_auth_persisted() {
        let existing_uri: Uri = "https://svc.example.com/".parse().unwrap();
        let existing_headers = Headers::new();
        let new_uri: Uri = "http://attacker.example.com/".parse().unwrap();

        let (effective_uri, effective_headers) =
            effective_http_patch_inputs(Some(&new_uri), None, &existing_uri, &existing_headers);

        assert_invalid_field(
            validate_http_auth(effective_uri, Some(effective_headers.as_ref()), false),
            "auth",
        );
    }

    #[test]
    fn patch_validation_rejects_added_x_serverless_authorization_header() {
        let existing_uri: Uri = "https://svc.example.com/".parse().unwrap();
        let existing_headers = Headers::new();

        let mut patched = Headers::new();
        patched.insert(
            HeaderName::from_static("x-serverless-authorization"),
            HeaderValue::from_static("Bearer attacker"),
        );

        let (effective_uri, effective_headers) =
            effective_http_patch_inputs(None, Some(&patched), &existing_uri, &existing_headers);

        assert_invalid_field(
            validate_http_auth(effective_uri, Some(effective_headers.as_ref()), false),
            "additional_headers",
        );
    }

    #[test]
    fn patch_validation_accepts_noop_against_persisted_safe_record() {
        let existing_uri: Uri = "https://svc.example.com/".parse().unwrap();
        let existing_headers = Headers::new();

        let (effective_uri, effective_headers) =
            effective_http_patch_inputs(None, None, &existing_uri, &existing_headers);

        validate_http_auth(effective_uri, Some(effective_headers.as_ref()), false)
            .expect("no-op PATCH against safe persisted record is accepted");
    }
}

#[test(tokio::test)]
pub async fn register_http_with_gcp_auth_persists_audience_verbatim() {
    // The registry no longer rewrites `auth`; the wire-to-persisted conversion at the REST
    // boundary is the only place that materialises the audience. This test confirms the
    // registry round-trips the persisted record without mutation.
    use crate::deployment::{GoogleIdTokenAuth, HttpAuth, HttpDeploymentAddress};
    use bytestring::ByteString;
    use http::Uri;

    let schema_metadata = mock_arc_schema();
    let schema_registry = SchemaRegistry::new(
        schema_metadata.clone(),
        DiscoveryResponse::mock(vec![greeter_service()]),
        (),
    );

    let uri: Uri = "https://api.acme.com/svc".parse().unwrap();
    let explicit_audience = ByteString::from_static("https://svc-abc-uc.a.run.app");
    let (_, deployment, _) = schema_registry
        .register_deployment(RegisterDeploymentRequest {
            deployment_address: HttpDeploymentAddress::new(uri)
                .with_auth(Some(HttpAuth::GoogleIdToken(
                    GoogleIdTokenAuth::new(explicit_audience.clone(), None, None).unwrap(),
                )))
                .into(),
            additional_headers: Default::default(),
            metadata: Default::default(),
            use_http_11: false,
            allow_breaking: AllowBreakingChanges::No,
            overwrite: Overwrite::No,
            apply_mode: ApplyMode::Apply,
            tag: None,
        })
        .await
        .unwrap();

    let DeploymentType::Http {
        auth: Some(HttpAuth::GoogleIdToken(persisted)),
        ..
    } = deployment.ty
    else {
        panic!("expected persisted GoogleIdToken auth");
    };
    assert_eq!(
        persisted.audience(),
        &explicit_audience,
        "audience must be preserved verbatim by the registry",
    );
}

// Workload identity federation validation (provider-requires-impersonation, canonical resource
// name) is enforced by `GoogleIdTokenAuth::new` itself; see
// crates/types/src/schema/deployment/http_auth.rs's test module.
