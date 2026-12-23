// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Logical table declarations shared by query adapters and storage implementations.
//!
//! One [`define_schema!`](crate::define_schema) block per table of the SQL
//! catalog, each the single source of truth for the table's columns and their
//! documentation, native and Arrow types, SQL names, value sets and sharding
//! columns. [`index`] declares the secondary index views over vqueue entries.
//!
//! To add a table: declare it here, then bind it to its physical records in the
//! storage crate that holds them.
//!
//! ## String types
//!
//! Arrow's offset-based string types hold the same text and differ only in the
//! offset that records where each value starts in an array: `Utf8` stores 4
//! bytes per value and caps an array below 2 GiB of text, `LargeUtf8` stores 8
//! bytes per value and has no practical cap.
//!
//! **A column is `Utf8` only if Restate bounds its values' length when they come
//! in.** Nothing else keeps a batch under the `Utf8` cap: a scan emits a batch
//! every N rows whatever their size, and the query memory limit doesn't count
//! the batch's string bytes. So:
//!
//! - **`Utf8`:** values Restate generates or validates to a short length: IDs,
//!   statuses and types, scopes and limit-key levels (at most 36 bytes each),
//!   and rule patterns.
//! - **`LargeUtf8`:** strings a user or an SDK provides without such a bound,
//!   and text built from them: service and handler names; object, state,
//!   promise and idempotency keys; journal entry and promise names; deployment
//!   endpoints; the SDK's server header (`last_attempt_server`); rule
//!   descriptions; targets and lock names; the elements of
//!   `sys_deployment.services`. Payload text, serialized JSON and invocation and
//!   promise failures are `LargeUtf8` too.
//! - **`LargeBinary`:** raw payloads.
//!
//! For example, `sys_invocation_status.id` is `Utf8` and
//! `sys_invocation_status.target_service_key` is `LargeUtf8`. The cluster
//! tables keep their `Utf8` strings, including diagnostics such as
//! `migration_jobs.last_error`, `registry.drop_reason` and
//! `partition_state.broken_reason`.
//!
//! **Related columns have the same type**, in tables and index views, so joins
//! on them need no cast. `sys_vqueue_entry_status.entry_id =
//! sys_invocation_status.id` joins two `Utf8` columns, and service names and
//! object keys are `LargeUtf8` in every table, so V2 can narrow one side's scan
//! to the other side's keys (a dynamic filter). `state.value_utf8 =
//! sys_invocation_status.id` still works, but DataFusion casts one side to the
//! other's type, which can stop the filter from narrowing the scan.
//!
//! These are V2's types. V1 keeps its own schemas: `LargeUtf8` for the strings
//! of the user tables and `Utf8` for those of the cluster tables. Its statistics
//! tables and `sys_blob` share the row builders with V2 and ask them for
//! `LargeUtf8`.

pub mod bifrost_read_streams;
pub mod blob;
pub mod config;
pub mod deployment;
pub mod index;
pub mod invocation_state;
pub mod invocation_status;
pub mod journal;
pub mod journal_events;
pub mod locks;
pub mod loglet_workers;
pub mod logs;
pub mod migration_jobs;
pub mod most_active_partition_keys;
pub mod most_active_targets;
pub mod nodes;
pub mod partition_features;
pub mod partition_replica_set;
pub mod partition_state;
pub mod partitions;
pub mod promise;
pub mod registry;
pub mod rules;
pub mod scheduler;
pub mod scope_counters;
pub mod service;
pub mod state;
pub mod stats;
pub mod user_limits;
pub mod vqueue_entry_status;
pub mod vqueue_meta;
