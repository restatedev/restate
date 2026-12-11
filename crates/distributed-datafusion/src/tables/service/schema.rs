// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_storage_query_api::tables::service::Service;
use restate_storage_query_api::tables::service_deployment::ServiceDeployment;

crate::tables::table_adapter!(pub(crate) SysServiceTable, SysServiceBuilder, Service);
crate::tables::table_adapter!(
    pub(crate) SysServiceDeploymentTable,
    SysServiceDeploymentBuilder,
    ServiceDeployment
);
