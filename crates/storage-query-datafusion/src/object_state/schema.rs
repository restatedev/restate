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

use crate::table_macro::*;

define_sort_order!(sys_object_state(partition_key));

define_table!(
    /// System state of Virtual Objects whose handlers use the explicit recovery protocol
    /// (experimental).
    ///
    /// System state is what the SDK keeps for itself, such as an embedded database. One row per
    /// system state key of each Virtual Object instance. The state handlers read and write is in
    /// `state`.
    sys_object_state(
    /// Internal column that is used for partitioning the services invocations. Can be ignored.
    partition_key: DataType::UInt64,

    /// The scope of the Virtual Object instance, if scoped. NULL for unscoped entries.
    scope: DataType::LargeUtf8,

    /// The name of the invoked service.
    service_name: DataType::LargeUtf8,

    /// The key of the Virtual Object.
    service_key: DataType::LargeUtf8,

    /// The `utf8` state key.
    key: DataType::LargeUtf8,

    /// The byte length of the state key. If you are writing a query that only needs to know the length,
    /// reading this field will be much more efficient than reading octet_length(key).
    key_length: DataType::UInt64,

    /// The value as `utf8`, when it is valid `utf8`.
    value_utf8: DataType::LargeUtf8,

    /// A binary, uninterpreted representation of the value. You can use the more specific column
    /// `value_utf8` if the value is a string.
    value: DataType::LargeBinary,

    /// The byte length of the value. If you are writing a query that only needs to know the length,
    /// reading this field will be much more efficient than reading length(value).
    value_length: DataType::UInt64,
));
