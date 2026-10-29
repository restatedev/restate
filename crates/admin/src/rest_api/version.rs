// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use axum::Json;
use axum::extract::State;

use restate_admin_rest_model::version::{
    AdminApiVersion, QueryEngineInformation, VersionInformation,
};
use restate_core::TaskCenter;
use restate_core::network::TransportConnect;
use restate_types::config::Configuration;
use restate_types::invocation::client::InvocationClient;
use restate_types::schema::registry::{DiscoveryClient, MetadataService, TelemetryClient};

use crate::state::AdminServiceState;

/// Min/max supported admin api versions by the server
pub const MIN_ADMIN_API_VERSION: AdminApiVersion = AdminApiVersion::V2;
pub const MAX_ADMIN_API_VERSION: AdminApiVersion = AdminApiVersion::V5;

/// Get version information
///
/// Returns the server version, supported Admin API versions, the advertised ingress endpoint, and
/// what the query engine offers.
#[utoipa::path(
    get,
    path = "/version",
    operation_id = "version",
    tag = "version",
    responses(
        (status = 200, description = "Server version information including supported API versions and ingress endpoint.", body = VersionInformation)
    )
)]
pub async fn version<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
) -> Json<VersionInformation>
where
    Metadata: MetadataService + Send + Sync + Clone + 'static,
    Discovery: DiscoveryClient + Send + Sync + Clone + 'static,
    Telemetry: TelemetryClient + Send + Sync + Clone + 'static,
    Invocations: InvocationClient + Send + Sync + Clone + 'static,
    Transport: TransportConnect,
{
    let default_engine = state.query_engine.default_version();
    let config = Configuration::pinned();
    Json(VersionInformation {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        min_admin_api_version: MIN_ADMIN_API_VERSION.as_repr(),
        max_admin_api_version: MAX_ADMIN_API_VERSION.as_repr(),
        ingress_endpoint: Some(TaskCenter::with_current(|tc| {
            config.ingress.advertised_address(tc.address_book())
        })),
        schema_registry_endpoint: config
            .admin
            .experimental_advertised
            .experimental_advertised_schema_registry_endpoint
            .clone(),
        ingress_mux_endpoint: config
            .admin
            .experimental_advertised
            .experimental_advertised_ingress_mux_endpoint
            .clone(),
        features: config.common.experimental.features(),
        query_engine: Some(QueryEngineInformation {
            default_engine: default_engine.name(),
            stats_tables: state.index_catalog.borrow().stats_tables,
        }),
    })
}
