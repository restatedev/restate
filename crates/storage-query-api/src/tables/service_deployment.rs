// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// The deployments that new invocations of each service are routed to.
    ///
    /// One row per service and route: the deployment that the invocations without a deployment
    /// tag go to, and the one of each tag. Since v1.8.2.
    service_deployment {
        name: "sys_service_deployment",
        sharding: ShardingScheme::Unsharded(None),
        columns {
            /// The name of the registered user service.
            #[starts_with]
            name: ReString => DataType::LargeUtf8,
            /// The deployment tag of the route. NULL for the invocations without a tag.
            tag: Option<ReString> => DataType::Utf8,
            /// The revision of the service that the route leads to.
            revision: u64 => DataType::UInt64,
            /// Whether the service is accessible through the ingress endpoint or not.
            public: bool => DataType::Boolean,
            /// The service type. Either `service` or `virtual_object` or `workflow`.
            #[values(["service", "virtual_object", "workflow"].map(ReString::from_static))]
            ty: ReString => DataType::Utf8,
            /// The ID of the deployment that the route leads to.
            deployment_id: ReString => DataType::Utf8,
        }
    }
}
