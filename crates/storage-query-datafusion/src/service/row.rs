// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_types::invocation::ServiceType;
use restate_types::schema::service::ServiceMetadata;

use super::schema::{SysServiceBuilder, SysServiceDeploymentBuilder};

fn service_type_name(ty: ServiceType) -> &'static str {
    match ty {
        ServiceType::Service => "service",
        ServiceType::VirtualObject => "virtual_object",
        ServiceType::Workflow => "workflow",
    }
}

#[inline]
pub(crate) fn append_service_row(
    builder: &mut SysServiceBuilder,
    service_metadata: ServiceMetadata,
) {
    let mut row = builder.row();
    row.name(service_metadata.name);
    row.revision(service_metadata.revision as u64);
    row.public(service_metadata.public);
    row.fmt_deployment_id(service_metadata.deployment_id);
    row.ty(service_type_name(service_metadata.ty))
}

#[inline]
pub(crate) fn append_service_deployment_row(
    builder: &mut SysServiceDeploymentBuilder,
    tag: Option<String>,
    service_metadata: ServiceMetadata,
) {
    let mut row = builder.row();
    row.name(service_metadata.name);
    if let Some(tag) = tag {
        row.tag(tag);
    }
    row.revision(service_metadata.revision as u64);
    row.public(service_metadata.public);
    row.fmt_deployment_id(service_metadata.deployment_id);
    row.ty(service_type_name(service_metadata.ty))
}
