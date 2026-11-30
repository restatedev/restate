// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// Only linked so hakari can unify features across the workspace.
use restate_workspace_hack as _;

mod header_map;
#[cfg(feature = "proto")]
mod proto;

pub mod default;
mod header_name;
pub mod header_value;
mod map_as_vec;
mod text_or_base64;
mod version;

pub use header_map::SerdeableHeaderHashMap;
pub use header_name::HeaderNameSerde;
pub use header_value::HeaderValueSerde;
pub use map_as_vec::{MapAsVec, MapAsVecItem};
#[cfg(feature = "proto")]
pub use proto::ProtobufEncoded;
pub use text_or_base64::TextOrBase64;
pub use version::VersionSerde;
