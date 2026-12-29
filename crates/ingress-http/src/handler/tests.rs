// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::convert::Infallible;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use futures::{FutureExt, stream};
use http::StatusCode;
use http::{HeaderValue, Method, Request, Response};
use http_body::Frame;
use http_body_util::{BodyExt, Empty, Full, StreamBody};
use tower::{ServiceBuilder, ServiceExt};
use tower_http::cors::CorsLayer;
use tracing_test::traced_test;

use super::ConnectInfo;
use super::Handler;
use super::health::HealthResponse;
use super::lookup::LookupResponse;
use super::mocks::*;
use super::service_handler::*;
use crate::MockRequestDispatcher;
use crate::handler::error::{HandlerError, X_RESTATE_ERROR_SOURCE};
use crate::handler::responses::X_RESTATE_ID;
use crate::layers::load_shed::LoadShedLayer;
use crate::layers::request_body_limit::RequestBodyLimitLayer;
use restate_core::TestCoreEnv;
use restate_test_util::{assert, assert_eq};
use restate_types::errors::InvocationError;
use restate_types::identifiers::{
    DeploymentId, IdempotencyId, InvocationId, ServiceId, WithInvocationId,
};
use restate_types::invocation::client::{
    AttachInvocationResponse, GetInvocationOutputResponse, InvocationOutput,
    InvocationOutputResponse, SubmittedInvocationNotification,
};
use restate_types::invocation::{
    DeploymentAffinity, DeploymentAffinityPolicy, InvocationQuery, InvocationRequest,
    InvocationTarget, InvocationTargetType, ServiceType, VirtualObjectHandlerType,
    WorkflowHandlerType,
};
use restate_types::live::Live;
use restate_types::net::address::SocketAddress;
use restate_types::schema::deployment::Deployment;
use restate_types::schema::invocation_target::{
    InputContentType, InputRules, InputValidationRule, InvocationTargetMetadata,
    OutputContentTypeRule, OutputRules,
};

#[restate_core::test]
#[traced_test]
async fn call_service() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header("Connection", "Close")
        .header("my-header", "my-value")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            Box::pin(ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_request.invocation_id()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (parts, response_body) = response.into_parts();
    assert!(parts.headers.contains_key(X_RESTATE_ID));
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

// Regression test for https://github.com/restatedev/restate/issues/4187:
// client-supplied `x-restate-*` headers must not be forwarded to the service.
// The namespace is reserved for the ingress, so a caller can neither inject
// arbitrary `x-restate-*` headers nor override the ones the ingress sets.
#[restate_core::test]
#[traced_test]
async fn ingress_overwrites_x_restate_headers() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        // Attempt to spoof the ingress-reserved path and inject an arbitrary
        // `x-restate-*` header.
        .header("x-restate-ingress-path", "/spoofed")
        .header("x-restate-foo", "bar")
        .header("my-header", "my-value")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            let headers = &invocation_request.header.headers;

            // Regular user headers are still forwarded.
            assert!(
                headers
                    .iter()
                    .any(|h| &*h.name == "my-header" && &*h.value == "my-value")
            );

            // The arbitrary client `x-restate-*` header is dropped.
            assert!(!headers.iter().any(|h| &*h.name == "x-restate-foo"));

            // `x-restate-ingress-path` is set by the ingress, exactly once, with
            // the real request path - not the client-supplied "/spoofed" value.
            let ingress_paths: Vec<_> = headers
                .iter()
                .filter(|h| &*h.name == "x-restate-ingress-path")
                .collect();
            assert_eq!(ingress_paths.len(), 1);
            assert_eq!(&*ingress_paths[0].value, "/greeter.Greeter/greet");

            Box::pin(ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_request.invocation_id()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
        });

    let response = handle(req, mock_dispatcher).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[restate_core::test]
#[traced_test]
async fn call_service_returning_terminal_failure() {
    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&GreetingRequest {
                person: "Francesco".to_string(),
            })
            .unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            Box::pin(ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_request.invocation_id()),
                completion_expiry_time: None,
                // A user terminal error carrying a transient-looking 503 status.
                response: InvocationOutputResponse::Failure(InvocationError::new(503u16, "boom")),
            })))
        });

    let response = handle(req, mock_dispatcher).await;

    // The user-controlled status is preserved, but the response is unambiguously tagged as an
    // invocation (not ingress) failure, so clients don't retry it as a transient error (#5152).
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(X_RESTATE_ERROR_SOURCE)
            .unwrap()
            .to_str()
            .unwrap(),
        "invocation"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["source"], "invocation");
    assert_eq!(value["code"], 503);
    assert_eq!(value["message"], "boom");
}

#[restate_core::test]
#[traced_test]
async fn call_service_with_get() {
    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::GET)
        .body(Empty::<Bytes>::default())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            assert!(invocation_request.body.is_empty());

            ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(InvocationId::mock_random()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            }))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(
        req,
        MockSchemas::default().with_service_and_target(
            "greeter.Greeter",
            "greet",
            InvocationTargetMetadata {
                input_rules: Arc::new(InputRules {
                    input_validation_rules: vec![InputValidationRule::NoBodyAndContentType],
                }),
                ..InvocationTargetMetadata::mock(InvocationTargetType::Service)
            },
        ),
        mock_dispatcher,
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn call_virtual_object() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.GreeterObject/my-key/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.GreeterObject"
            );
            assert_eq!(invocation_request.header.target.key().unwrap(), &"my-key");
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            Box::pin(ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(InvocationId::mock_random()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn send_service() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet/send")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_send()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let _: SendResponse = serde_json::from_slice(&response_bytes).unwrap();
}

#[restate_core::test]
#[traced_test]
async fn send_with_delay_service() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet/send?delay=PT1M")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_send()
        .return_once(|invocation_request| {
            // Get the function invocation and assert on it
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");
            assert!(invocation_request.header.execution_time.is_some());

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let _: SendResponse = serde_json::from_slice(&response_bytes).unwrap();
}

#[restate_core::test]
#[traced_test]
async fn send_virtual_object() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.GreeterObject/my-key/greet/send")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_send()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.GreeterObject"
            );
            assert_eq!(invocation_request.header.target.key().unwrap(), &"my-key");
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let _: SendResponse = serde_json::from_slice(&response_bytes).unwrap();
}

#[restate_core::test]
#[traced_test]
async fn idempotency_key_parsing() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header(IDEMPOTENCY_KEY, "123456")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            assert_eq!(
                invocation_request.header.idempotency_key,
                Some(ByteString::from_static("123456"))
            );
            assert_eq!(
                invocation_request.header.completion_retention_duration(),
                Duration::from_secs(60 * 60 * 24)
            );

            ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(InvocationId::mock_random()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn idempotency_key_and_send() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet/send")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header(IDEMPOTENCY_KEY, "123456")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_send()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            assert_eq!(
                invocation_request.header.idempotency_key,
                Some(ByteString::from_static("123456"))
            );
            assert_eq!(
                invocation_request.header.completion_retention_duration(),
                Duration::from_secs(60 * 60 * 24)
            );

            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let _: SendResponse = serde_json::from_slice(&response_bytes).unwrap();
}

#[restate_core::test]
#[traced_test]
async fn idempotency_key_and_send_with_different_invocation_id() {
    let greeting_req = GreetingRequest {
        person: "Francesco".to_string(),
    };

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet/send")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header(IDEMPOTENCY_KEY, "123456")
        .body(Full::new(Bytes::from(
            serde_json::to_vec(&greeting_req).unwrap(),
        )))
        .unwrap();

    let expected_invocation_id = InvocationId::generate(
        &InvocationTarget::service("greeter.Greeter", "greet"),
        Some(&ByteString::from_static("123456")),
    );

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_send()
        .return_once(|invocation_request| {
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.Greeter"
            );
            assert_eq!(invocation_request.header.target.handler_name(), "greet");

            let greeting_req: GreetingRequest =
                serde_json::from_slice(&invocation_request.body).unwrap();
            assert_eq!(&greeting_req.person, "Francesco");

            assert_eq!(
                invocation_request.header.idempotency_key,
                Some(ByteString::from_static("123456"))
            );
            assert_eq!(
                invocation_request.header.completion_retention_duration(),
                Duration::from_secs(60 * 60 * 24)
            );

            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let send_response: SendResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(send_response.invocation_id, expected_invocation_id);
}

#[restate_core::test]
#[traced_test]
async fn attach_with_invocation_id() {
    let invocation_id = InvocationId::mock_random();

    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata::mock(InvocationTargetType::Service),
    );

    let req = hyper::Request::builder()
        .uri(format!(
            "http://localhost/restate/invocation/{invocation_id}/attach"
        ))
        .method(Method::GET)
        .header("content-type", "application/json")
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_attach_invocation()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Invocation(invocation_id),
                actual_invocation_query
            );

            ready(Ok(AttachInvocationResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn attach_with_idempotency_id_to_unkeyed_service() {
    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata::mock(InvocationTargetType::Service),
    );
    let invocation_id = InvocationId::mock_random();

    let req = hyper::Request::builder()
        .uri("http://localhost/restate/invocation/greeter.Greeter/greet/myid/attach")
        .method(Method::GET)
        .header("content-type", "application/json")
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_attach_invocation()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::IdempotencyId(IdempotencyId::new(
                    "greeter.Greeter".into(),
                    None,
                    "greet".into(),
                    "myid".into(),
                    None,
                )),
                actual_invocation_query
            );

            ready(Ok(AttachInvocationResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn attach_with_idempotency_id_to_keyed_service() {
    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
            VirtualObjectHandlerType::Exclusive,
        )),
    );
    let invocation_id = InvocationId::mock_random();

    let req = hyper::Request::builder()
        .uri("http://localhost/restate/invocation/greeter.Greeter/mygreet/greet/myid/attach")
        .method(Method::GET)
        .header("content-type", "application/json")
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_attach_invocation()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::IdempotencyId(IdempotencyId::new(
                    "greeter.Greeter".into(),
                    Some("mygreet".into()),
                    "greet".into(),
                    "myid".into(),
                    None,
                )),
                actual_invocation_query
            );

            ready(Ok(AttachInvocationResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::virtual_object(
                        "greeter.Greeter",
                        "mygreet",
                        "greet",
                        VirtualObjectHandlerType::Exclusive,
                    ),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn get_output_with_invocation_id() {
    let invocation_id = InvocationId::mock_random();

    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata::mock(InvocationTargetType::Service),
    );

    let req = hyper::Request::builder()
        .uri(format!(
            "http://localhost/restate/invocation/{invocation_id}/output"
        ))
        .method(Method::GET)
        .header("content-type", "application/json")
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_get_invocation_output()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Invocation(invocation_id),
                actual_invocation_query
            );

            ready(Ok(GetInvocationOutputResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn get_output_with_workflow_key() {
    let service_id = ServiceId::new(None, "MyWorkflow", "my-key");

    let mock_schemas = MockSchemas::default().with_service_and_target(
        &service_id.service_name,
        "run",
        InvocationTargetMetadata::mock(InvocationTargetType::Workflow(
            WorkflowHandlerType::Workflow,
        )),
    );

    let req = hyper::Request::builder()
        .uri(format!(
            "http://localhost/restate/workflow/{}/{}/output",
            service_id.service_name, service_id.key
        ))
        .method(Method::GET)
        .header("content-type", "application/json")
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_get_invocation_output()
        .return_once(|actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Workflow(service_id.clone()),
                actual_invocation_query
            );

            ready(Ok(GetInvocationOutputResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: None,
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::workflow(
                        service_id.service_name,
                        service_id.key,
                        "run",
                        WorkflowHandlerType::Workflow,
                    ),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn bad_path_service() {
    let response = handle(
        hyper::Request::get("http://localhost/greeter.Greeter")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = handle(
        hyper::Request::get("http://localhost/greeter.Greeter/greet/sendbla")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = handle(
        hyper::Request::get("http://localhost/greeter.Greeter/greet/send/bla")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[restate_core::test]
#[traced_test]
async fn bad_path_virtual_object() {
    let response = handle(
        hyper::Request::get("http://localhost/greeter.GreeterObject/my-key")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = handle(
        hyper::Request::get("http://localhost/greeter.GreeterObject/my-key/greet/sendbla")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = handle(
        hyper::Request::get("http://localhost/greeter.GreeterObject/my-key/greet/send/bla")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[restate_core::test]
#[traced_test]
async fn unknown_service() {
    let response = handle(
        hyper::Request::get(
            "http://localhost/whatevernotexistingservice/whatevernotexistinghandler",
        )
        .body(Empty::<Bytes>::default())
        .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    // Ingress-generated errors are tagged as such, both in the header and the body (see #5152)
    assert_eq!(
        response
            .headers()
            .get(X_RESTATE_ERROR_SOURCE)
            .unwrap()
            .to_str()
            .unwrap(),
        "ingress"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["source"], "ingress");
}

#[restate_core::test]
#[traced_test]
async fn unknown_handler() {
    let response = handle(
        hyper::Request::get("http://localhost/greeter.Greeter/whatevernotexistinghandler")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[restate_core::test]
#[traced_test]
async fn private_service() {
    let response = handle_with_schemas_and_dispatcher(
        hyper::Request::get("http://localhost/greeter.GreeterPrivate/greet")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockSchemas::default().with_service_and_target(
            "greeter.GreeterPrivate",
            "greet",
            InvocationTargetMetadata {
                public: false,
                ..InvocationTargetMetadata::mock(InvocationTargetType::Service)
            },
        ),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[restate_core::test]
#[traced_test]
async fn invalid_input() {
    let response = handle_with_schemas_and_dispatcher(
        hyper::Request::get("http://localhost/greeter.Greeter/greet")
            .header("content-type", "application/cbor")
            .body(Empty::<Bytes>::default())
            .unwrap(),
        MockSchemas::default().with_service_and_target(
            "greeter.Greeter",
            "greet",
            InvocationTargetMetadata {
                input_rules: Arc::new(InputRules {
                    input_validation_rules: vec![InputValidationRule::ContentType {
                        content_type: InputContentType::MimeTypeAndSubtype(
                            "application".into(),
                            "json".into(),
                        ),
                    }],
                }),
                ..InvocationTargetMetadata::mock(InvocationTargetType::Service)
            },
        ),
        MockRequestDispatcher::default(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

const SIZE_LIMIT_BYTES: usize = 1024;

#[restate_core::test]
#[traced_test]
async fn request_with_content_length_exceeding_limit_rejected_early() {
    // Content-Length declares the body is larger than the configured limit.
    // RequestBodyLimit rejects with 413 before the handler runs, so the
    // dispatcher must never be touched (the strict mock would panic on any
    // unexpected call), using the same ingress error envelope as streamed 413s
    // while preserving CORS headers.
    let big_body = Bytes::from(vec![b'a'; SIZE_LIMIT_BYTES * 2]);
    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header(http::header::ORIGIN, "https://example.com")
        .header(http::header::CONTENT_LENGTH, big_body.len().to_string())
        .body(Full::new(big_body))
        .unwrap();

    let response =
        handle_with_size_limit(req, SIZE_LIMIT_BYTES, MockRequestDispatcher::default()).await;

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response.headers().get(X_RESTATE_ERROR_SOURCE),
        Some(&HeaderValue::from_static("ingress"))
    );
    assert_eq!(
        response.headers().get(http::header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    assert_eq!(
        response
            .headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://example.com"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "code": 413,
            "message": "request payload exceeds size limit",
            "source": "ingress",
        })
    );
}

#[restate_core::test]
#[traced_test]
async fn streaming_request_exceeding_limit_returns_413() {
    // Body has no Content-Length and streams in 64-byte chunks past the limit.
    // The handler starts reading; once cumulative bytes exceed the limit, the
    // body emits a LengthLimitError, which maps to the same 413 envelope as
    // declared Content-Length rejections.
    let chunk = Bytes::from(vec![b'a'; 64]);
    let chunks = (SIZE_LIMIT_BYTES / chunk.len()) + 2;
    let frames: Vec<Result<Frame<Bytes>, Infallible>> = (0..chunks)
        .map(|_| Ok(Frame::data(chunk.clone())))
        .collect();
    let body = StreamBody::new(stream::iter(frames));

    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .header("content-type", "application/json")
        .header(http::header::ORIGIN, "https://example.com")
        .body(body)
        .unwrap();

    let response =
        handle_with_size_limit(req, SIZE_LIMIT_BYTES, MockRequestDispatcher::default()).await;

    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response.headers().get(X_RESTATE_ERROR_SOURCE),
        Some(&HeaderValue::from_static("ingress"))
    );
    assert_eq!(
        response.headers().get(http::header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    assert_eq!(
        response
            .headers()
            .get(http::header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static("https://example.com"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "code": 413,
            "message": "request payload exceeds size limit",
            "source": "ingress",
        })
    );
}

#[tokio::test]
async fn load_shed_returns_429_with_retry_after_and_ingress_envelope() {
    let svc = ServiceBuilder::new()
        .layer(LoadShedLayer::new(0))
        .service_fn(|_req: Request<Empty<Bytes>>| async {
            Ok::<_, Infallible>(Response::new(tonic::body::Body::empty()))
        });

    let req = hyper::Request::builder()
        .uri("http://localhost/restate/health")
        .method(Method::GET)
        .body(Empty::<Bytes>::new())
        .unwrap();

    let response = svc.oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response.headers().get(X_RESTATE_ERROR_SOURCE),
        Some(&HeaderValue::from_static("ingress"))
    );
    assert_eq!(
        response.headers().get(http::header::RETRY_AFTER),
        Some(&HeaderValue::from_static("1"))
    );
    assert_eq!(
        response.headers().get(http::header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/json"))
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "code": 429,
            "message": "too many requests, the ingress is overloaded. Retry later.",
            "source": "ingress",
        })
    );

    // User-controlled invocation 429 must not gain an ingress Retry-After header.
    let invocation_429: Response<Full<Bytes>> =
        HandlerError::Invocation(InvocationError::new(429u16, "user rate limit")).into_response();
    assert_eq!(invocation_429.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        invocation_429.headers().get(X_RESTATE_ERROR_SOURCE),
        Some(&HeaderValue::from_static("invocation"))
    );
    assert!(
        invocation_429
            .headers()
            .get(http::header::RETRY_AFTER)
            .is_none()
    );
}

#[restate_core::test]
#[traced_test]
async fn set_custom_content_type_on_response() {
    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata {
            output_rules: Arc::new(OutputRules {
                content_type_rule: OutputContentTypeRule::Set {
                    content_type: HeaderValue::from_static("application/cbor"),
                    set_content_type_if_empty: false,
                    has_json_schema: false,
                },
                json_schema: None,
            }),
            ..InvocationTargetMetadata::mock(InvocationTargetType::Service)
        },
    );
    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .body(Empty::<Bytes>::default())
        .unwrap();

    // Case when the response is empty
    let response = handle_with_schemas_and_dispatcher(
        req.clone(),
        mock_schemas.clone(),
        expect_invocation_and_reply_with_empty(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("content-type").is_none());

    // Case when the response is non-empty
    let response = handle_with_schemas_and_dispatcher(
        req.clone(),
        mock_schemas,
        expect_invocation_and_reply_with_non_empty(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/cbor"
    );
}

#[restate_core::test]
#[traced_test]
async fn set_custom_content_type_on_empty_response() {
    let mock_schemas = MockSchemas::default().with_service_and_target(
        "greeter.Greeter",
        "greet",
        InvocationTargetMetadata {
            output_rules: Arc::new(OutputRules {
                content_type_rule: OutputContentTypeRule::Set {
                    content_type: HeaderValue::from_static("application/protobuf"),
                    set_content_type_if_empty: true,
                    has_json_schema: false,
                },
                json_schema: None,
            }),
            ..InvocationTargetMetadata::mock(InvocationTargetType::Service)
        },
    );
    let req = hyper::Request::builder()
        .uri("http://localhost/greeter.Greeter/greet")
        .method(Method::POST)
        .body(Empty::<Bytes>::default())
        .unwrap();

    // Case when the response is empty
    let response = handle_with_schemas_and_dispatcher(
        req.clone(),
        mock_schemas.clone(),
        expect_invocation_and_reply_with_empty(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/protobuf"
    );

    // Case when the response is non-empty
    let response = handle_with_schemas_and_dispatcher(
        req.clone(),
        mock_schemas,
        expect_invocation_and_reply_with_non_empty(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/protobuf"
    );
}

#[restate_core::test]
#[traced_test]
async fn health() {
    let req = hyper::Request::builder()
        .uri("http://localhost/restate/health")
        .method(Method::GET)
        .body(Empty::<Bytes>::default())
        .unwrap();

    let response = handle(req, MockRequestDispatcher::default()).await;

    assert_eq!(response.status(), StatusCode::OK);
    let (_, response_body) = response.into_parts();
    let response_bytes = response_body.collect().await.unwrap().to_bytes();
    let _: HealthResponse = serde_json::from_slice(&response_bytes).unwrap();
}

fn expect_invocation_and_reply_with_empty() -> MockRequestDispatcher {
    let mut mock_dispatcher = MockRequestDispatcher::new();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            ready(Ok(InvocationOutput {
                request_id: Default::default(),
                completion_expiry_time: None,
                invocation_id: Some(invocation_request.invocation_id()),
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    Bytes::new(),
                ),
            }))
            .boxed()
        });

    mock_dispatcher
}

fn expect_invocation_and_reply_with_non_empty() -> MockRequestDispatcher {
    let mut mock_dispatcher = MockRequestDispatcher::new();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_request.invocation_id()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    Bytes::from_static(b"123"),
                ),
            }))
            .boxed()
        });

    mock_dispatcher
}

const DEPLOYMENT_VERSION_ID: &str = "greeter-v2";

/// Mock schemas where the deployment with version id [`DEPLOYMENT_VERSION_ID`] serves
/// `greeter.Greeter/greet` and `greeter.Greeter/greetV2`, which the latest revision doesn't have.
fn mock_schemas_with_versioned_deployment() -> (MockSchemas, DeploymentId) {
    let mut deployment = Deployment::mock();
    deployment.version_id = Some(DEPLOYMENT_VERSION_ID.to_owned());
    let deployment_id = deployment.id;

    let mut schemas = mock_schemas();
    schemas.2.mock_deployment(deployment);
    schemas.1.add_for_deployment(
        deployment_id,
        "greeter.Greeter",
        ServiceType::Service,
        ["greet", "greetV2"].map(|handler| {
            (
                handler,
                InvocationTargetMetadata::mock(InvocationTargetType::Service),
            )
        }),
    );
    (schemas, deployment_id)
}

fn send_with_deployment_version(handler: &str, deployment_version: &str) -> Request<Empty<Bytes>> {
    hyper::Request::post(format!("http://localhost/greeter.Greeter/{handler}/send"))
        .header("x-restate-deployment-version", deployment_version)
        .body(Empty::<Bytes>::default())
        .unwrap()
}

fn accept_send(
    dispatcher: &mut MockRequestDispatcher,
    check: impl FnOnce(&InvocationRequest) + Send + 'static,
) {
    dispatcher
        .expect_send()
        .return_once(move |invocation_request| {
            check(&invocation_request);
            ready(Ok(SubmittedInvocationNotification {
                request_id: Default::default(),
                execution_time: None,
                is_new_invocation: true,
            }))
            .boxed()
        });
}

#[restate_core::test]
#[traced_test]
async fn deployment_version_header_requires_that_deployment() {
    let (schemas, deployment_id) = mock_schemas_with_versioned_deployment();
    let mut mock_dispatcher = MockRequestDispatcher::default();
    accept_send(&mut mock_dispatcher, move |invocation_request| {
        assert_eq!(
            invocation_request.header.deployment_affinity,
            Some(DeploymentAffinity {
                deployment_id,
                policy: DeploymentAffinityPolicy::Required,
            })
        );
    });

    let response = handle_with_schemas_and_dispatcher(
        send_with_deployment_version("greet", DEPLOYMENT_VERSION_ID),
        schemas,
        mock_dispatcher,
    )
    .await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[restate_core::test]
#[traced_test]
async fn deployment_version_header_reaches_handler_missing_in_latest() {
    let (schemas, _) = mock_schemas_with_versioned_deployment();
    let mut mock_dispatcher = MockRequestDispatcher::default();
    accept_send(&mut mock_dispatcher, |_| {});

    let response = handle_with_schemas_and_dispatcher(
        send_with_deployment_version("greetV2", DEPLOYMENT_VERSION_ID),
        schemas,
        mock_dispatcher,
    )
    .await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[restate_core::test]
#[traced_test]
async fn deployment_version_header_parses_keyed_revision() {
    let (mut schemas, deployment_id) = mock_schemas_with_versioned_deployment();
    schemas.1.add_for_deployment(
        deployment_id,
        "greeter.Greeter",
        ServiceType::VirtualObject,
        [(
            "greet",
            InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
                VirtualObjectHandlerType::Exclusive,
            )),
        )],
    );

    let mut mock_dispatcher = MockRequestDispatcher::default();
    accept_send(&mut mock_dispatcher, |invocation_request| {
        assert_eq!(
            invocation_request.header.target,
            InvocationTarget::virtual_object(
                "greeter.Greeter",
                "my-key",
                "greet",
                VirtualObjectHandlerType::Exclusive,
            )
        );
    });

    let request = hyper::Request::post("http://localhost/greeter.Greeter/my-key/greet/send")
        .header("x-restate-deployment-version", DEPLOYMENT_VERSION_ID)
        .body(Empty::<Bytes>::default())
        .unwrap();
    let response = handle_with_schemas_and_dispatcher(request, schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[restate_core::test]
#[traced_test]
async fn deployment_version_header_parses_unkeyed_revision() {
    let (mut schemas, _) = mock_schemas_with_versioned_deployment();
    schemas.1.add(
        "greeter.Greeter",
        ServiceType::VirtualObject,
        [(
            "greet",
            InvocationTargetMetadata::mock(InvocationTargetType::VirtualObject(
                VirtualObjectHandlerType::Exclusive,
            )),
        )],
    );

    let mut mock_dispatcher = MockRequestDispatcher::default();
    accept_send(&mut mock_dispatcher, |invocation_request| {
        assert_eq!(
            invocation_request.header.target,
            InvocationTarget::service("greeter.Greeter", "greet")
        );
    });

    let request = hyper::Request::post("http://localhost/restate/send/greeter.Greeter/greet")
        .header("x-restate-deployment-version", DEPLOYMENT_VERSION_ID)
        .body(Empty::<Bytes>::default())
        .unwrap();
    let response = handle_with_schemas_and_dispatcher(request, schemas, mock_dispatcher).await;

    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[restate_core::test]
#[traced_test]
async fn unknown_deployment_version_is_not_found() {
    let (schemas, _) = mock_schemas_with_versioned_deployment();

    let response = handle_with_schemas_and_dispatcher(
        send_with_deployment_version("greet", "greeter-v3"),
        schemas,
        MockRequestDispatcher::default(),
    )
    .await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[restate_core::test]
#[traced_test]
async fn unknown_deployment_version_is_unavailable_while_schema_is_loading() {
    for uri in [
        "http://localhost/greeter.Greeter/greet/send",
        "http://localhost/restate/send/greeter.Greeter/greet",
    ] {
        let mut schemas = mock_schemas();
        schemas.mark_not_ready();
        let request = hyper::Request::post(uri)
            .header("x-restate-deployment-version", "greeter-v3")
            .body(Empty::<Bytes>::default())
            .unwrap();

        let response =
            handle_with_schemas_and_dispatcher(request, schemas, MockRequestDispatcher::default())
                .await;

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}

pub async fn handle_with_schemas_and_dispatcher<B: http_body::Body + Send + 'static>(
    mut req: Request<B>,
    schemas: MockSchemas,
    dispatcher: MockRequestDispatcher,
) -> Response<Full<Bytes>>
where
    <B as http_body::Body>::Error: std::error::Error + Send + Sync + 'static,
    <B as http_body::Body>::Data: Send + Sync + 'static,
{
    let _env = TestCoreEnv::create_with_single_node(1, 1).await;

    req.extensions_mut()
        .insert(ConnectInfo::new(SocketAddress::Anonymous));
    req.extensions_mut().insert(opentelemetry::Context::new());

    let handler_fut =
        Handler::new(Live::from_value(schemas), Arc::new(dispatcher), false).oneshot(req);

    handler_fut.await.unwrap()
}

pub async fn handle<B: http_body::Body + Send + 'static>(
    req: Request<B>,
    mock_request_dispatcher: MockRequestDispatcher,
) -> Response<Full<Bytes>>
where
    <B as http_body::Body>::Error: std::error::Error + Send + Sync + 'static,
    <B as http_body::Body>::Data: Send + Sync + 'static,
{
    handle_with_schemas_and_dispatcher(req, mock_schemas(), mock_request_dispatcher).await
}

async fn handle_with_size_limit<B>(
    mut req: Request<B>,
    size_limit: usize,
    dispatcher: MockRequestDispatcher,
) -> Response<Full<Bytes>>
where
    B: http_body::Body + Send + 'static,
    <B as http_body::Body>::Data: Send + Sync + 'static,
    <B as http_body::Body>::Error: std::error::Error + Send + Sync + 'static,
{
    let _env = TestCoreEnv::create_with_single_node(1, 1).await;

    req.extensions_mut()
        .insert(ConnectInfo::new(SocketAddress::Anonymous));
    req.extensions_mut().insert(opentelemetry::Context::new());

    let svc = ServiceBuilder::new()
        .layer(CorsLayer::very_permissive())
        .layer(RequestBodyLimitLayer::new(size_limit))
        .service(Handler::new(
            Live::from_value(mock_schemas()),
            Arc::new(dispatcher),
            false,
        ));

    svc.oneshot(req).await.unwrap()
}

// -- /restate attach / output / lookup ------------------------------------

#[restate_core::test]
#[traced_test]
async fn attach_with_id_path() {
    let invocation_id = InvocationId::mock_random();

    let req = hyper::Request::builder()
        .uri(format!("http://localhost/restate/attach/{invocation_id}"))
        .method(Method::GET)
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_attach_invocation()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Invocation(invocation_id),
                actual_invocation_query
            );

            ready(Ok(AttachInvocationResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[restate_core::test]
#[traced_test]
async fn output_with_id_path() {
    let invocation_id = InvocationId::mock_random();

    let req = hyper::Request::builder()
        .uri(format!("http://localhost/restate/output/{invocation_id}"))
        .method(Method::GET)
        .body(Empty::<Bytes>::new())
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_get_invocation_output()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Invocation(invocation_id),
                actual_invocation_query
            );

            ready(Ok(GetInvocationOutputResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[restate_core::test]
#[traced_test]
async fn lookup_idempotency_unkeyed_returns_deterministic_id() {
    let body = serde_json::json!({
        "target": "idempotentInvocation",
        "service": "greeter.Greeter",
        "handler": "greet",
        "idempotencyKey": "K1"
    });
    let req = hyper::Request::builder()
        .uri("http://localhost/restate/lookup")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();

    let response = handle(req, MockRequestDispatcher::default()).await;
    assert_eq!(response.status(), StatusCode::OK);

    let response_bytes = response.into_body().collect().await.unwrap().to_bytes();
    let lookup_response: LookupResponse = serde_json::from_slice(&response_bytes).unwrap();

    let expected = InvocationId::generate(
        &InvocationTarget::service("greeter.Greeter", "greet"),
        Some("K1"),
    );
    assert_eq!(lookup_response.invocation_id, expected);
}

#[restate_core::test]
#[traced_test]
async fn lookup_by_invocation_id_echoes_id() {
    let invocation_id = InvocationId::mock_random();
    let body = serde_json::json!({
        "target": "invocation",
        "invocationId": invocation_id.to_string(),
    });
    let req = hyper::Request::builder()
        .uri("http://localhost/restate/lookup")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();

    let response = handle(req, MockRequestDispatcher::default()).await;
    assert_eq!(response.status(), StatusCode::OK);

    let response_bytes = response.into_body().collect().await.unwrap().to_bytes();
    let lookup_response: LookupResponse = serde_json::from_slice(&response_bytes).unwrap();

    assert_eq!(lookup_response.invocation_id, invocation_id);
}

#[restate_core::test]
#[traced_test]
async fn attach_by_target_with_idempotency() {
    let invocation_id = InvocationId::mock_random();
    let body = serde_json::json!({
        "target": "idempotentInvocation",
        "service": "greeter.Greeter",
        "handler": "greet",
        "idempotencyKey": "K1"
    });
    let req = hyper::Request::builder()
        .uri("http://localhost/restate/attach")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_attach_invocation()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::IdempotencyId(IdempotencyId::new(
                    "greeter.Greeter".into(),
                    None,
                    "greet".into(),
                    "K1".into(),
                    None,
                )),
                actual_invocation_query
            );

            ready(Ok(AttachInvocationResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::service("greeter.Greeter", "greet"),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "Igal".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle(req, mock_dispatcher).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response_bytes = response.into_body().collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "Igal");
}

#[restate_core::test]
#[traced_test]
async fn output_by_target_with_workflow() {
    let invocation_id = InvocationId::mock_random();
    let body = serde_json::json!({
        "target": "workflow",
        "workflowName": "MyWorkflow",
        "workflowKey": "wf-1"
    });
    let req = hyper::Request::builder()
        .uri("http://localhost/restate/output")
        .method(Method::POST)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
        .unwrap();

    let mock_schemas = MockSchemas::default().with_service_and_target(
        "MyWorkflow",
        "run",
        InvocationTargetMetadata::mock(InvocationTargetType::Workflow(
            WorkflowHandlerType::Workflow,
        )),
    );

    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_get_invocation_output()
        .return_once(move |actual_invocation_query| {
            assert_eq!(
                InvocationQuery::Workflow(ServiceId::new(None, "MyWorkflow", "wf-1")),
                actual_invocation_query
            );

            ready(Ok(GetInvocationOutputResponse::Ready(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_id),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    InvocationTarget::workflow(
                        "MyWorkflow",
                        "wf-1",
                        "run",
                        WorkflowHandlerType::Workflow,
                    ),
                    serde_json::to_vec(&GreetingResponse {
                        greeting: "done".to_string(),
                    })
                    .unwrap()
                    .into(),
                ),
            })))
            .boxed()
        });

    let response = handle_with_schemas_and_dispatcher(req, mock_schemas, mock_dispatcher).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response_bytes = response.into_body().collect().await.unwrap().to_bytes();
    let response_value: GreetingResponse = serde_json::from_slice(&response_bytes).unwrap();
    assert_eq!(response_value.greeting, "done");
}

#[restate_core::test]
#[traced_test]
async fn scoped_virtual_object_allowed() {
    let mut mock_dispatcher = MockRequestDispatcher::default();
    mock_dispatcher
        .expect_call()
        .return_once(|invocation_request| {
            assert!(invocation_request.header.target.scope().is_some());
            assert_eq!(
                invocation_request.header.target.service_name(),
                "greeter.GreeterObject"
            );
            ready(Ok(InvocationOutput {
                request_id: Default::default(),
                invocation_id: Some(invocation_request.invocation_id()),
                completion_expiry_time: None,
                response: InvocationOutputResponse::Success(
                    invocation_request.header.target.clone(),
                    Bytes::new(),
                ),
            }))
            .boxed()
        });

    let response = handle(
        hyper::Request::builder()
            .uri("http://localhost/restate/scope/sc1/call/greeter.GreeterObject/my-key/greet")
            .method(Method::POST)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap(),
        mock_dispatcher,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}
