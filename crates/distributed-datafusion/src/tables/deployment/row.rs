// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::identifiers::ServiceRevision;
use restate_types::schema::deployment::{Deployment, DeploymentRouting, DeploymentType};
use restate_util_string::ReString;

use super::schema::SysDeploymentBuilder;

#[inline]
pub(crate) fn append_deployment_row(
    builder: &mut SysDeploymentBuilder,
    deployment: Deployment,
    services: Vec<(String, ServiceRevision)>,
    routing: DeploymentRouting,
) {
    let mut row = builder.row();
    row.fmt_id(deployment.id);
    row.ty(match deployment.ty {
        DeploymentType::Http { .. } => "http",
        DeploymentType::Lambda { .. } => "lambda",
    });
    row.fmt_endpoint(deployment.address_display());
    row.created_at(deployment.created_at.as_u64() as i64);
    row.min_service_protocol_version(
        deployment
            .supported_protocol_versions
            .start()
            .unsigned_abs(),
    );
    row.max_service_protocol_version(deployment.supported_protocol_versions.end().unsigned_abs());
    if row.is_services_defined() {
        row.services(
            services
                .into_iter()
                .map(|(name, _)| Some(ReString::from(name)))
                .collect(),
        );
    }
    if row.is_tags_defined() {
        row.tags(
            routing
                .tags
                .into_iter()
                .map(|tag| Some(ReString::from(tag)))
                .collect(),
        );
    }
    row.draining(routing.drained_at.is_some());
}
