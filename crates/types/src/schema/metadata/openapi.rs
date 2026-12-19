// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::HashMap;

use serde_json::{Value, json};

use restate_utoipa::openapi::extensions::Extensions;
use restate_utoipa::openapi::path::{Operation, Parameter, ParameterIn};
use restate_utoipa::openapi::request_body::RequestBody;
use restate_utoipa::openapi::*;

use super::Handler;
use crate::identifiers::ServiceRevision;
use crate::invocation::ServiceType;
use crate::net::address::{AdvertisedAddress, HttpIngressPort, PeerNetAddress};
use crate::schema::invocation_target::{InputValidationRule, OutputContentTypeRule};

#[derive(Debug, Clone)]
pub(super) struct ServiceOpenAPI {
    rpc_paths: Paths,
    send_paths: Paths,
    extensions: Option<Extensions>,
    components: Components,
}

impl ServiceOpenAPI {
    pub(super) fn infer(
        service_name: &str,
        service_type: ServiceType,
        service_metadata: &HashMap<String, String>,
        handlers: &HashMap<String, Handler>,
    ) -> Self {
        let mut schemas_collector = Vec::new();

        let service_path_segment = if service_type.is_keyed() {
            Cow::Owned(format!("{service_name}/{{key}}"))
        } else {
            Cow::Borrowed(service_name)
        };

        let mut call_parameters: Vec<RefOr<Parameter>> = vec![];
        if service_type.is_keyed() {
            call_parameters.push(parameters_ref(KEY_PARAMETER_REF_NAME).into());
        }
        if service_type != ServiceType::Workflow {
            call_parameters.push(parameters_ref(IDEMPOTENCY_KEY_HEADER_PARAMETER_REF_NAME).into());
        }
        call_parameters.push(parameters_ref(DEPLOYMENT_VERSION_HEADER_PARAMETER_REF_NAME).into());

        // Scoped call/send carry the scope key from the path plus an optional limit key.
        let mut scoped_call_parameters: Vec<RefOr<Parameter>> =
            vec![parameters_ref(SCOPE_PARAMETER_REF_NAME).into()];
        scoped_call_parameters.extend(call_parameters.iter().cloned());
        scoped_call_parameters.push(parameters_ref(LIMIT_KEY_HEADER_PARAMETER_REF_NAME).into());

        let mut rpc_paths = Paths::builder();
        let mut send_paths = Paths::builder();
        for (handler_name, handler_schemas) in handlers {
            let operation_id = handler_name;
            let summary = Some(handler_name.clone());
            let scoped_summary = Some(format!("{handler_name} (with scope)"));

            if !handler_schemas.public.unwrap_or(true) {
                // We don't generate the OpenAPI route for that.
                continue;
            }

            let request_body =
                infer_handler_request_body(operation_id, handler_schemas, &mut schemas_collector);
            let response =
                infer_handler_response(operation_id, handler_schemas, &mut schemas_collector);

            let extensions = if !handler_schemas.metadata.is_empty() {
                Some(
                    Extensions::builder()
                        .add(
                            "x-restate-extensions",
                            serde_json::to_value(&handler_schemas.metadata)
                                .expect("Serialization of map<string, string> should never fail!"),
                        )
                        .build(),
                )
            } else {
                None
            };

            let call_item = PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(summary.clone())
                        .operation_id(Some(operation_id.clone()))
                        .description(Some(
                            handler_schemas
                                .documentation
                                .as_ref()
                                .cloned()
                                .unwrap_or_else(|| {
                                    format!(
                                        "Call {service_name} handler {handler_name} and wait for response"
                                    )
                                }),
                        ))
                        .parameters(Some(call_parameters.clone()))
                        .request_body(request_body.clone())
                        .response("200", response.clone())
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .extensions(extensions.clone())
                        .build(),
                )
                .build();
            rpc_paths = rpc_paths.path(
                format!("/restate/call/{service_path_segment}/{handler_name}"),
                call_item,
            );

            let send_item = PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(summary)
                        .operation_id(Some(format!("{operation_id}Send")))
                        .description(Some(
                            handler_schemas
                                .documentation
                                .as_ref()
                                .cloned()
                                .unwrap_or_else(|| {
                                    format!("Send request to {service_name} handler {handler_name}")
                                }),
                        ))
                        .parameters(Some(call_parameters.clone()))
                        .parameter(parameters_ref(DELAY_PARAMETER_REF_NAME))
                        .tag(SEND_TAG_NAME.to_string())
                        .request_body(request_body.clone())
                        .response("202", responses_ref(SEND_RESPONSE_REF_NAME))
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .extensions(extensions.clone())
                        .build(),
                )
                .build();
            send_paths = send_paths.path(
                format!("/restate/send/{service_path_segment}/{handler_name}"),
                send_item,
            );

            // Scoped variants: same call/send but under `/restate/scope/{scopeKey}/...`,
            // carrying the concurrency scope and an optional limit key.
            let scoped_call_item = PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(scoped_summary.clone())
                        .operation_id(Some(format!("{operation_id}Scoped")))
                        .description(Some(handler_schemas.documentation.as_ref().cloned().unwrap_or_else(|| {
                            format!(
                                "Call {service_name} handler {handler_name} within the concurrency scope and wait for response"
                            )
                        })))
                        .parameters(Some(scoped_call_parameters.clone()))
                        .request_body(request_body.clone())
                        .response("200", response)
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .extensions(extensions.clone())
                        .build(),
                )
                .build();
            rpc_paths = rpc_paths.path(
                format!("/restate/scope/{{scope}}/call/{service_path_segment}/{handler_name}"),
                scoped_call_item,
            );

            let scoped_send_item = PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(scoped_summary)
                        .operation_id(Some(format!("{operation_id}SendScoped")))
                        .description(Some(handler_schemas.documentation.as_ref().cloned().unwrap_or_else(|| {
                            format!("Send request to {service_name} handler {handler_name} within the concurrency scope")
                        })))
                        .parameters(Some(scoped_call_parameters.clone()))
                        .parameter(parameters_ref(DELAY_PARAMETER_REF_NAME))
                        .tag(SEND_TAG_NAME.to_string())
                        .request_body(request_body)
                        .response("202", responses_ref(SEND_RESPONSE_REF_NAME))
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .extensions(extensions)
                        .build(),
                )
                .build();
            send_paths = send_paths.path(
                format!("/restate/scope/{{scope}}/send/{service_path_segment}/{handler_name}"),
                scoped_send_item,
            );
        }

        ServiceOpenAPI {
            rpc_paths: rpc_paths.build(),
            send_paths: send_paths.build(),
            extensions: if !service_metadata.is_empty() {
                Some(
                    Extensions::builder()
                        .add(
                            "x-restate-extensions",
                            serde_json::to_value(service_metadata)
                                .expect("Serialization of map<string, string> should never fail!"),
                        )
                        .build(),
                )
            } else {
                None
            },
            components: Components::builder()
                .schemas_from_iter(schemas_collector.into_iter().map(|(schema_name, schema)| {
                    let ref_refix = format!("#/components/schemas/{schema_name}");
                    (schema_name, normalize_schema_refs(&ref_refix, schema))
                }))
                .build(),
        }
    }

    /// Returns the OpenAPI contract of this individual service
    pub(super) fn to_openapi_contract(
        &self,
        service_name: &str,
        ingress_url: AdvertisedAddress<HttpIngressPort>,
        documentation: Option<&str>,
        revision: ServiceRevision,
    ) -> Value {
        let mut components = restate_components();

        // Make sure Restate components appear last in the list
        let mut restate_components_schemas = components.schemas.clone();
        components.schemas.clear();
        components
            .schemas
            .append(&mut self.components.schemas.clone());
        components.schemas.append(&mut restate_components_schemas);

        let mut paths = self.rpc_paths.clone();
        paths.merge(self.send_paths.clone());
        paths.merge(invocation_output_status_paths());

        let servers = match ingress_url.into_address().unwrap() {
            // we are not going to expose the unix-socket address via openapi
            PeerNetAddress::Uds(_) => None,
            PeerNetAddress::Http(uri) => Some(vec![
                Server::builder()
                    .description(Some("Restate Ingress URL"))
                    .url(uri.to_string())
                    .build(),
            ]),
        };

        serde_json::to_value(
            OpenApi::builder()
                .info(
                    Info::builder()
                        .title(service_name.to_owned())
                        .version(revision.to_string())
                        .description(documentation)
                        .extensions(self.extensions.clone())
                        .build(),
                )
                .servers(servers)
                .paths(paths)
                .tags(Some(restate_tags()))
                .components(Some(components))
                .build(),
        )
        .expect("Mapping OpenAPI to JSON should never fail")
    }
}

fn request_schema_name(operation_id: &str) -> String {
    format!("{operation_id}Request")
}

fn request_schema_ref(operation_id: &str) -> Ref {
    Ref::new(format!(
        "#/components/schemas/{}",
        request_schema_name(operation_id)
    ))
}

fn response_schema_name(operation_id: &str) -> String {
    format!("{operation_id}Response")
}

fn response_schema_ref(operation_id: &str) -> Ref {
    Ref::new(format!(
        "#/components/schemas/{}",
        response_schema_name(operation_id)
    ))
}

fn infer_handler_request_body(
    operation_id: &str,
    handler_schemas: &Handler,
    schemas_collector: &mut Vec<(String, Schema)>,
) -> Option<RequestBody> {
    let mut is_required = true;
    if handler_schemas
        .input_rules
        .input_validation_rules
        .contains(&InputValidationRule::NoBodyAndContentType)
    {
        is_required = false;
    }

    // This whole thing is a byproduct of how we store
    let content_type_and_schema = if let Some(r) = handler_schemas
        .input_rules
        .input_validation_rules
        .iter()
        .find(|rule| matches!(rule, InputValidationRule::ContentType { .. }))
    {
        match r {
            InputValidationRule::ContentType { content_type } => {
                Some((content_type.to_string(), Content::new::<Schema>(None)))
            }
            _ => unreachable!(),
        }
    } else if let Some(r) = handler_schemas
        .input_rules
        .input_validation_rules
        .iter()
        .find(|rule| matches!(rule, InputValidationRule::JsonValue { .. }))
    {
        match r {
            InputValidationRule::JsonValue {
                content_type,
                schema,
            } => {
                let mut schema = Schema::new(schema.clone().unwrap_or(Value::Bool(true)));
                if schema.0 == Value::Bool(true) {
                    // Even though the boolean schema true is valid Json Schema,
                    // tools generally like more the {} schema more.
                    schema.0 = Value::Object(Default::default());
                }

                schemas_collector.push((request_schema_name(operation_id), schema));

                Some((
                    content_type.to_string(),
                    Content::new(Some(request_schema_ref(operation_id))),
                ))
            }
            _ => unreachable!(),
        }
    } else {
        None
    };

    if let Some((content_type, content)) = content_type_and_schema {
        Some(
            RequestBody::builder()
                .required(Some(if is_required {
                    Required::True
                } else {
                    Required::False
                }))
                .content(content_type, content)
                .build(),
        )
    } else {
        None
    }
}

fn infer_handler_response(
    operation_id: &str,
    handler_schemas: &Handler,
    schemas_collector: &mut Vec<(String, Schema)>,
) -> Response {
    match (
        &handler_schemas.output_rules.json_schema,
        &handler_schemas.output_rules.content_type_rule,
    ) {
        (_, OutputContentTypeRule::None) => Response::builder().description("Empty").build(),
        (None, OutputContentTypeRule::Set { content_type, .. }) => Response::builder()
            .content(
                content_type
                    .to_str()
                    .expect("content_type should have been checked before during registration"),
                Content::builder().build(),
            )
            .build(),
        (Some(schema), OutputContentTypeRule::Set { content_type, .. }) => {
            let schema = Schema::new(schema.clone());
            schemas_collector.push((response_schema_name(operation_id), schema));

            Response::builder()
                .content(
                    content_type
                        .to_str()
                        .expect("content_type should have been checked before during registration"),
                    Content::new(Some(response_schema_ref(operation_id))),
                )
                .build()
        }
    }
}

/// Global (not per-handler) endpoints to attach to, read the output of, or check the status of an
/// invocation. Each verb has a `GET /restate/{verb}/{invocationId}` variant addressing the
/// invocation by id, and a `POST /restate/{verb}` variant whose body (`RestateInvocationTarget`)
/// selects the target by invocation id, workflow key, or idempotency target.
fn invocation_output_status_paths() -> Paths {
    Paths::builder()
        .path(
            "/restate/attach/{invocationId}",
            PathItem::builder()
                .operation(
                    HttpMethod::Get,
                    Operation::builder()
                        .summary(Some("Attach to invocation by id".to_string()))
                        .operation_id(Some("attachInvocation".to_string()))
                        .description(Some(
                            "Attach to a running invocation and wait for it to finish.".to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .parameter(parameters_ref(INVOCATION_ID_PARAMETER_REF_NAME))
                        .response("200", invocation_output_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .path(
            "/restate/attach",
            PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(Some("Attach to invocation by target".to_string()))
                        .operation_id(Some("attachInvocationByTarget".to_string()))
                        .description(Some(
                            "Attach to a running invocation and wait for it to finish.".to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .request_body(Some(invocation_target_request_body()))
                        .response("200", invocation_output_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .path(
            "/restate/output/{invocationId}",
            PathItem::builder()
                .operation(
                    HttpMethod::Get,
                    Operation::builder()
                        .summary(Some("Get invocation output by id".to_string()))
                        .operation_id(Some("getInvocationOutput".to_string()))
                        .description(Some(
                            "Get the output of an invocation, if it has already completed."
                                .to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .parameter(parameters_ref(INVOCATION_ID_PARAMETER_REF_NAME))
                        .response("200", invocation_output_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("470", responses_ref(INVOCATION_NOT_READY_RESPONSE_REF_NAME))
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .path(
            "/restate/output",
            PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(Some("Get invocation output by target".to_string()))
                        .operation_id(Some("getInvocationOutputByTarget".to_string()))
                        .description(Some(
                            "Get the output of an invocation, if it has already completed."
                                .to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .request_body(Some(invocation_target_request_body()))
                        .response("200", invocation_output_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("470", responses_ref(INVOCATION_NOT_READY_RESPONSE_REF_NAME))
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .path(
            "/restate/status/{invocationId}",
            PathItem::builder()
                .operation(
                    HttpMethod::Get,
                    Operation::builder()
                        .summary(Some("Get invocation status by id".to_string()))
                        .operation_id(Some("getInvocationStatus".to_string()))
                        .description(Some(
                            "Get the lifecycle status of an invocation.".to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .parameter(parameters_ref(INVOCATION_ID_PARAMETER_REF_NAME))
                        .response("200", invocation_status_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .path(
            "/restate/status",
            PathItem::builder()
                .operation(
                    HttpMethod::Post,
                    Operation::builder()
                        .summary(Some("Get invocation status by target".to_string()))
                        .operation_id(Some("getInvocationStatusByTarget".to_string()))
                        .description(Some(
                            "Get the lifecycle status of an invocation.".to_string(),
                        ))
                        .tag(INVOCATION_OUTPUT_STATUS_TAG_NAME.to_string())
                        .request_body(Some(invocation_target_request_body()))
                        .response("200", invocation_status_response())
                        .response(
                            "404",
                            responses_ref(INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME),
                        )
                        .response("default", responses_ref(GENERIC_ERROR_RESPONSE_REF_NAME))
                        .build(),
                )
                .build(),
        )
        .build()
}

fn invocation_target_request_body() -> RequestBody {
    RequestBody::builder()
        .required(Some(Required::True))
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(schemas_ref(INVOCATION_TARGET_SCHEMA_REF_NAME)))
                .build(),
        )
        .build()
}

fn invocation_output_response() -> Response {
    Response::builder()
        .description(
            "Invocation output. The content type and body mirror the invoked handler's response.",
        )
        .build()
}

fn invocation_status_response() -> Response {
    Response::builder()
        .description("Invocation status")
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(schemas_ref(INVOCATION_STATUS_SCHEMA_REF_NAME)))
                .example(Some(json!({
                    "stage": "completed",
                    "error": {
                        "code": 500,
                        "message": "My user-thrown terminal error"
                    }
                })))
                .build(),
        )
        .build()
}

fn restate_components() -> Components {
    Components::builder()
        .parameter(DELAY_PARAMETER_REF_NAME, delay_parameter())
        .parameter(KEY_PARAMETER_REF_NAME, key_parameter())
        .parameter(
            IDEMPOTENCY_KEY_HEADER_PARAMETER_REF_NAME,
            idempotency_key_header_parameter(),
        )
        .parameter(INVOCATION_ID_PARAMETER_REF_NAME, invocation_id_parameter())
        .parameter(SCOPE_PARAMETER_REF_NAME, scope_parameter())
        .parameter(
            LIMIT_KEY_HEADER_PARAMETER_REF_NAME,
            limit_key_header_parameter(),
        )
        .parameter(
            DEPLOYMENT_VERSION_HEADER_PARAMETER_REF_NAME,
            deployment_version_header_parameter(),
        )
        .response(GENERIC_ERROR_RESPONSE_REF_NAME, generic_error_response())
        .response(
            INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME,
            invocation_not_found_error_response(),
        )
        .response(
            INVOCATION_NOT_READY_RESPONSE_REF_NAME,
            invocation_not_ready_error_response(),
        )
        .response(SEND_RESPONSE_REF_NAME, send_response())
        .schema(
            RESTATE_ERROR_SCHEMA_REF_NAME,
            Schema::new(restate_error_json_schema()),
        )
        .schema(
            INVOCATION_TARGET_SCHEMA_REF_NAME,
            Schema::new(invocation_target_json_schema()),
        )
        .schema(
            INVOCATION_STATUS_SCHEMA_REF_NAME,
            Schema::new(invocation_status_json_schema()),
        )
        .build()
}

fn parameters_ref(name: &str) -> Ref {
    Ref::new(format!("#/components/parameters/{name}"))
}

fn schemas_ref(name: &str) -> Ref {
    Ref::new(format!("#/components/schemas/{name}"))
}

fn responses_ref(name: &str) -> Ref {
    Ref::new(format!("#/components/responses/{name}"))
}

const DELAY_PARAMETER_REF_NAME: &str = "delay";

fn delay_parameter() -> Parameter {
    Parameter::builder()
        .name("delay")
        .parameter_in(ParameterIn::Query)
        .schema(Some(
            string_json_schema()
        ))
        .example(Some(Value::String("10s".to_string())))
        .required(Required::False)
        .description(Some("Specify the delay to execute the operation, for more info check the [delay documentation](https://docs.restate.dev/invoke/http#sending-a-delayed-message-over-http)"))
        .build()
}

const KEY_PARAMETER_REF_NAME: &str = "key";

fn key_parameter() -> Parameter {
    Parameter::builder()
        .name("key")
        .parameter_in(ParameterIn::Path)
        .schema(Some(string_json_schema()))
        .required(Required::True)
        .build()
}

const IDEMPOTENCY_KEY_HEADER_PARAMETER_REF_NAME: &str = "idempotencyKeyHeader";

fn idempotency_key_header_parameter() -> Parameter {
    Parameter::builder()
        .name("idempotency-key")
        .parameter_in(ParameterIn::Header)
        .schema(Some(
            string_json_schema()
        ))
        .required(Required::False)
        .description(Some("Idempotency key to execute the request, for more details checkout the [idempotency key documentation](https://docs.restate.dev/invoke/http#invoke-a-handler-idempotently)."))
        .build()
}

const INVOCATION_ID_PARAMETER_REF_NAME: &str = "invocationId";

fn invocation_id_parameter() -> Parameter {
    Parameter::builder()
        .name("invocationId")
        .parameter_in(ParameterIn::Path)
        .schema(Some(string_json_schema()))
        .required(Required::True)
        .description(Some("Invocation identifier."))
        .build()
}

const SCOPE_PARAMETER_REF_NAME: &str = "scope";

fn scope_parameter() -> Parameter {
    Parameter::builder()
        .name("scope")
        .parameter_in(ParameterIn::Path)
        .schema(Some(string_json_schema()))
        .required(Required::True)
        .description(Some("Concurrency scope, for more details checkout the [flow control documentation](https://docs.restate.dev/services/flow-control)."))
        .build()
}

const LIMIT_KEY_HEADER_PARAMETER_REF_NAME: &str = "limitKeyHeader";

fn limit_key_header_parameter() -> Parameter {
    Parameter::builder()
        .name("x-restate-limit-key")
        .parameter_in(ParameterIn::Header)
        .schema(Some(string_json_schema()))
        .required(Required::False)
        .description(Some("Limit key applied within the concurrency scope, for more details checkout the [flow control documentation](https://docs.restate.dev/services/flow-control)."))
        .build()
}

const DEPLOYMENT_VERSION_HEADER_PARAMETER_REF_NAME: &str = "deploymentVersionHeader";

fn deployment_version_header_parameter() -> Parameter {
    Parameter::builder()
        .name("x-restate-deployment-version")
        .parameter_in(ParameterIn::Header)
        .schema(Some(string_json_schema()))
        .required(Required::False)
        .description(Some("Deployment version id, or deployment id, of the deployment that must run the invocation. The request is validated against the handler as served by that deployment, which doesn't need to be the latest one."))
        .build()
}

const GENERIC_ERROR_RESPONSE_REF_NAME: &str = "GenericError";

fn generic_error_response() -> Response {
    Response::builder()
        .description("Error response")
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(schemas_ref(RESTATE_ERROR_SCHEMA_REF_NAME)))
                .example(Some(error_response_example()))
                .build(),
        )
        .build()
}

// Ideally we code generate this
fn error_response_example() -> Value {
    json!({
        "code": 500,
        "message": "Internal server error",
        "source": "invocation"
    })
}

const INVOCATION_NOT_FOUND_ERROR_RESPONSE_REF_NAME: &str = "InvocationNotFoundError";

fn invocation_not_found_error_response() -> Response {
    Response::builder()
        .description("Invocation not found")
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(schemas_ref(RESTATE_ERROR_SCHEMA_REF_NAME)))
                .example(Some(invocation_not_found_error_response_example()))
                .build(),
        )
        .build()
}

fn invocation_not_found_error_response_example() -> Value {
    json!({
        "message": "invocation not found",
        "source": "ingress"
    })
}

const INVOCATION_NOT_READY_RESPONSE_REF_NAME: &str = "InvocationNotReadyError";

fn invocation_not_ready_error_response() -> Response {
    Response::builder()
        .description("Invocation still running, output is not ready yet")
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(schemas_ref(RESTATE_ERROR_SCHEMA_REF_NAME)))
                .example(Some(invocation_not_ready_error_response_example()))
                .build(),
        )
        .build()
}

fn invocation_not_ready_error_response_example() -> Value {
    json!({
        "message": "the invocation exists but has not completed yet",
        "source": "ingress"
    })
}

const SEND_RESPONSE_REF_NAME: &str = "Send";

fn send_response() -> Response {
    Response::builder()
        .description("The invocation was accepted for asynchronous execution. Inspect the `status` field to tell whether this call created a new invocation (`Accepted`) or matched one that had already been accepted, e.g. via the same idempotency key (`PreviouslyAccepted`).")
        .content(
            "application/json",
            ContentBuilder::new()
                .schema(Some(Schema::new(send_response_json_schema())))
                .example(Some(send_response_example()))
                .build(),
        )
        .build()
}

// Ideally we code generate this
fn send_response_json_schema() -> Value {
    json!({
        "type": "object",
        "title": "RestateSendResponse",
        "properties": {
            "invocationId": {
                "type": "string"
            },
            "status": {
                "type": "string",
                "description": "'Accepted' if this call created a new invocation, 'PreviouslyAccepted' if it matched an invocation that had already been accepted (e.g. same idempotency key).",
                "enum": ["Accepted", "PreviouslyAccepted"]
            },
            "executionTime": {
                "type": "string",
                "format": "date-time",
                "description": "Time when the invocation will be executed, in case 'delay' is used"
            }
        },
        "required": ["invocationId", "status"],
        "additionalProperties": false
    })
}

// Ideally we code generate this
fn send_response_example() -> Value {
    json!({
        "invocationId": "inv_1gdJBtdVEcM942bjcDmb1c1khoaJe11Hbz",
        "status": "Accepted",
    })
}

fn string_json_schema() -> Schema {
    Schema::new(json!({"type": "string"}))
}

const RESTATE_ERROR_SCHEMA_REF_NAME: &str = "RestateError";

// Ideally we code generate this
fn restate_error_json_schema() -> Value {
    json!({
        "type": "object",
        "title": "RestateError",
        "description": "Generic error used by Restate to propagate Terminal errors/exceptions back to callers",
        "properties": {
            "code": {
                "type": "number",
                "title": "error code"
            },
            "message": {
                "type": "string",
                "title": "Error message"
            },
            "source": {
                "type": "string",
                "title": "Error source",
                "description": "Discriminates errors generated by the ingress from the terminal outcome of the invocation. 'ingress' errors carry a Restate-controlled HTTP status code following the usual HTTP semantics, while 'invocation' errors carry a user-controlled status code. Also available in the 'x-restate-error-source' response header.",
                "enum": ["ingress", "invocation"]
            },
            "stacktrace": {
                "type": "string",
                "title": "Stacktrace of the error"
            },
            "metadata": {
                "type": "object",
                "title": "Additional metadata map",
                "additionalProperties": {
                    "type": "string"
                }
            }
        },
        "required": ["message", "source"],
        "additionalProperties": false,
        "examples": [
            {
                "code": 500,
                "message": "My user-thrown terminal error",
                "source": "invocation",
                "stacktrace": "TerminalError: My user-thrown terminal error\n    at greet (greeter.ts:12:11)"
            },
            {
                "message": "invocation not found",
                "source": "ingress"
            }
        ]
    })
}

const INVOCATION_TARGET_SCHEMA_REF_NAME: &str = "RestateInvocationTarget";

// Mirror of the ingress `InvocationTargetRequest` body used by the POST attach/output/status routes.
fn invocation_target_json_schema() -> Value {
    json!({
        "title": "RestateInvocationTarget",
        "description": "Identifies an invocation, either directly by its id, or indirectly via a workflow key or an idempotency target.",
        "oneOf": [
            {
                "type": "object",
                "title": "By invocation id",
                "properties": {
                    "target": { "type": "string", "enum": ["invocation"] },
                    "invocationId": { "type": "string" }
                },
                "required": ["target", "invocationId"]
            },
            {
                "type": "object",
                "title": "By workflow key",
                "properties": {
                    "target": { "type": "string", "enum": ["workflow"] },
                    "scope": { "type": "string" },
                    "workflowName": { "type": "string" },
                    "workflowKey": { "type": "string" }
                },
                "required": ["target", "workflowName", "workflowKey"]
            },
            {
                "type": "object",
                "title": "By idempotency target",
                "properties": {
                    "target": { "type": "string", "enum": ["idempotentInvocation"] },
                    "scope": { "type": "string" },
                    "service": { "type": "string" },
                    "key": { "type": "string" },
                    "handler": { "type": "string" },
                    "idempotencyKey": { "type": "string" }
                },
                "required": ["target", "service", "handler", "idempotencyKey"]
            }
        ]
    })
}

const INVOCATION_STATUS_SCHEMA_REF_NAME: &str = "RestateInvocationStatus";

// Mirror of the ingress `InvocationStatusResponse` body returned by the attach/output/status routes.
fn invocation_status_json_schema() -> Value {
    json!({
        "type": "object",
        "title": "RestateInvocationStatus",
        "description": "Status of an invocation.",
        "properties": {
            "stage": {
                "type": "string",
                "title": "Lifecycle stage",
                "description": "'created' (accepted but not yet started), 'started' (running), or 'completed' (finished, with either success or failure).",
                "enum": ["created", "started", "completed"]
            },
            "error": {
                "type": "object",
                "title": "Terminal error",
                "description": "Present only when 'stage' is 'completed' and the invocation failed; omitted otherwise.",
                "properties": {
                    "code": { "type": "number", "title": "Error code" },
                    "message": { "type": "string", "title": "Error message" },
                    "stacktrace": { "type": "string", "title": "Stacktrace of the error" },
                    "metadata": {
                        "type": "object",
                        "title": "Additional metadata map",
                        "additionalProperties": { "type": "string" }
                    }
                },
                "required": ["code", "message"]
            }
        },
        "required": ["stage"],
        "additionalProperties": false,
        "examples": [
            { "stage": "started" },
            {
                "stage": "completed",
                "error": {
                    "code": 500,
                    "message": "My user-thrown terminal error",
                    "stacktrace": "TerminalError: My user-thrown terminal error\n    at greet (greeter.ts:12:11)"
                }
            }
        ]
    })
}

const SEND_TAG_NAME: &str = "Send to handler";
const INVOCATION_OUTPUT_STATUS_TAG_NAME: &str = "Invocations output and status";

fn restate_tags() -> Vec<Tag> {
    vec![
        Tag::builder()
            .name(SEND_TAG_NAME)
            .description(Some("Send to handler".to_string()))
            .external_docs(Some(ExternalDocs::new(
                "https://docs.restate.dev/invoke/http",
            )))
            .build(),
        Tag::builder()
            .name(INVOCATION_OUTPUT_STATUS_TAG_NAME)
            .description(Some(
                "Attach to, read the output of, or check the status of an invocation".to_string(),
            ))
            .external_docs(Some(ExternalDocs::new(
                "https://docs.restate.dev/invoke/http",
            )))
            .build(),
    ]
}

// We need to normalize all the $refs in the schema to append the ref_prefix
fn normalize_schema_refs(ref_prefix: &str, mut schema: Schema) -> Schema {
    normalize_schema_refs_inner(ref_prefix, &mut schema.0);
    schema
}

fn normalize_schema_refs_inner(ref_prefix: &str, schema: &mut Value) {
    match schema {
        Value::Array(array_value) => {
            for val in array_value.iter_mut() {
                normalize_schema_refs_inner(ref_prefix, val)
            }
        }
        Value::Object(obj_value) => {
            // Replace $ref attribute, if existing and starts with #
            if let Some(ref_value) = obj_value.get_mut("$ref")
                && let Some(str_ref_value) = ref_value.as_str()
                && str_ref_value.starts_with('#')
            {
                *ref_value = Value::String(format!(
                    "{ref_prefix}{}",
                    str_ref_value.trim_start_matches('#')
                ));
            }

            for val in obj_value.values_mut() {
                normalize_schema_refs_inner(ref_prefix, val)
            }
        }
        _ => {}
    }
}
