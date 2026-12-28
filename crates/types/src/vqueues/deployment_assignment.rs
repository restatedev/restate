// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/// How an entry is tied to a deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DeploymentAssignment {
    /// Not pinned yet, but asked to run on the deployment.
    Affinity,
    /// Pinned to the deployment, whether or not it had an affinity before.
    Pinned,
}

impl DeploymentAssignment {
    pub const VALUES: [DeploymentAssignment; 2] = [Self::Affinity, Self::Pinned];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Affinity => "affinity",
            Self::Pinned => "pinned",
        }
    }
}
