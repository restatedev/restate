// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_storage_api::vqueue_table::Stage;
use restate_types::Scope;
use restate_types::identifiers::{InvocationId, PartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::EffectiveStatus;
use restate_util_string::ReString;

use crate::selection::domain::Domain;
use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Persisted invocation status and metadata.
    invocation_status {
        name: "sys_invocation_status",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: false },
        sharding_columns { partition_key: PartitionKey, id: InvocationId, scope: Scope },
        // Unscoped invocations are keyed by their service key. That rule is
        // conditional on a NULL scope, so it prunes shards but is not a sharding column.
        shard_keys: |domains: InvocationStatusDomains| {
            super::state::partition_keys(
                Domain::all(),
                domains.scope,
                domains.target_service_key.try_map_values(Clone::clone),
            )
        },
        primary_key: id,
        columns {
            /// Internal column that is used for partitioning the services invocations. Can be ignored.
            partition_key: PartitionKey => DataType::UInt64,
            /// [Invocation ID](/services/invocation/managing-invocations#invocation-id).
            id: InvocationId => DataType::Utf8,
            /// Canonical invocation ID: the invocation ID followed by the sequence number of the
            /// record that created the invocation, e.g. `inv_..._42`. NULL if the sequence number
            /// is unknown.
            /// Since v1.8.1.
            canonical_id: Option<ReString> => DataType::Utf8,
            /// The VQueue assigned to the the invocation. NULL if invocation was not migrated to vqueues.
            /// Since v1.7.0.
            vqueue_id: Option<ReString> => DataType::Utf8,
            /// Either `inboxed` or `scheduled` or `invoked` or `suspended` or `paused` or `completed`.
            /// Since v1.8.2, it follows the invocation's `effective_status`: `new` is `inboxed`;
            /// `ready`, `yielded`, `backing-off` and `running` are `invoked`; a finished outcome is
            /// `completed`; the others keep their name. An invocation without a vqueue entry, or
            /// whose effective status is NULL, shows its stored status.
            /// Deprecated since v1.8.2: use `effective_status`, `stage` and `completed`.
            #[values(
                ["inboxed", "scheduled", "invoked", "suspended", "paused", "completed"]
                    .map(ReString::from_static)
            )]
            status: ReString => DataType::Utf8,
            /// If `status = 'completed'`, this contains either `success` or `failure`.
            /// Since v1.8.2, it follows the invocation's `effective_status`: `success` for
            /// `succeeded`, `failure` for `failed`, `killed` and `cancelled`, NULL otherwise. An
            /// invocation without a vqueue entry, or whose effective status is NULL, shows its
            /// stored result.
            /// Deprecated since v1.8.2: use `effective_status`.
            #[values([
                None,
                Some(ReString::from_static("success")),
                Some(ReString::from_static("failure")),
            ])]
            completion_result: Option<ReString> => DataType::Utf8,
            /// If `status = 'completed' AND completion_result = 'failure'`, this contains the error cause
            completion_failure: Option<ReString> => DataType::LargeUtf8,
            /// If `status = 'completed' AND completion_result = 'failure'`, this contains the error code
            completion_failure_code: Option<u32> => DataType::UInt32,
            /// Invocation Target. Format for plain services: `ServiceName/HandlerName`, e.g.
            /// `Greeter/greet`. Format for virtual objects/workflows: `VirtualObjectName/Key/HandlerName`,
            /// e.g. `Greeter/Francesco/greet`.
            target: ReString => DataType::LargeUtf8,
            /// The name of the invoked service.
            #[starts_with]
            target_service_name: ReString => DataType::LargeUtf8,
            /// The key of the virtual object or the workflow ID. Null for regular services.
            #[starts_with]
            target_service_key: Option<ReString> => DataType::LargeUtf8,
            /// The invoked handler.
            #[starts_with]
            target_handler_name: ReString => DataType::LargeUtf8,
            /// The service type. Either `service` or `virtual_object` or `workflow`.
            target_service_ty: ReString => DataType::Utf8,
            /// The scope of the invocation for vqueue partitioning, if scoped. NULL for unscoped invocations.
            /// Since v1.7.0.
            #[starts_with]
            scope: Option<ReString> => DataType::Utf8,
            /// The limit key that was used for the invocation. NULL if no limit key was set.
            /// Since v1.7.0.
            #[starts_with]
            limit_key: Option<ReString> => DataType::Utf8,
            /// Idempotency key, if any.
            idempotency_key: Option<ReString> => DataType::LargeUtf8,
            /// Either:
            /// * `ingress` if the invocation was created externally.
            /// * `service` if the invocation was created by another Restate service.
            /// * `subscription` if the invocation was created by a subscription (e.g. Kafka).
            /// * `restart_as_new` if the invocation was created by restarting an old invocation as new.
            /// * `ingress_ingestion` if the invocation was created by the ingestion API.
            invoked_by: ReString => DataType::Utf8,
            /// The caller [Invocation ID](/services/invocation/managing-invocations#invocation-id) if `invoked_by = 'service'`.
            invoked_by_id: Option<ReString> => DataType::Utf8,
            /// The subscription id if `invoked_by = 'subscription'`.
            invoked_by_subscription_id: Option<ReString> => DataType::Utf8,
            /// The name of caller service if `invoked_by = 'service'`.
            #[starts_with]
            invoked_by_service_name: Option<ReString> => DataType::LargeUtf8,
            /// The caller invocation target if `invoked_by = 'service'`.
            invoked_by_target: Option<ReString> => DataType::LargeUtf8,
            /// The original invocation id if `invoked_by = 'restart_as_new'`.
            restarted_from: Option<ReString> => DataType::Utf8,
            /// The ID of the service deployment that started processing this invocation, and will continue
            /// to do so (e.g. for retries). This gets set after the first journal entry has been stored for
            /// this invocation.
            pinned_deployment_id: Option<ReString> => DataType::Utf8,
            /// The negotiated protocol version used for this invocation.
            /// This gets set after the first journal entry has been stored for this invocation.
            pinned_service_protocol_version: Option<u32> => DataType::UInt32,
            /// The ID of the deployment this invocation runs on if possible, until it is pinned to a
            /// deployment. Set when the caller of this invocation declares a deployment affinity.
            affinity_deployment_id: Option<ReString> => DataType::Utf8,
            /// The deployment affinity policy of this invocation, either:
            /// * `preferred`: run on `affinity_deployment_id` if possible, otherwise on the latest
            ///   deployment.
            /// * `required`: run only on `affinity_deployment_id`, failing the invocation otherwise.
            affinity_policy: Option<ReString> => DataType::Utf8,
            /// The ID of the trace that is assigned to this invocation. Only relevant when tracing is
            /// enabled.
            trace_id: Option<ReString> => DataType::Utf8,
            /// The number of journal entries durably logged for this invocation.
            journal_size: Option<u32> => DataType::UInt32,
            /// The number of commands generated by this invocation, stored in the journal.
            /// Only relevant when pinned_service_protocol_version >= 4.
            journal_commands_size: Option<u32> => DataType::UInt32,
            /// Timestamp indicating the start of this invocation.
            created_at: MillisSinceEpoch => TimestampMillisecond,
            /// restate-server version in use when this invocation was created.
            created_using_restate_version: ReString => DataType::Utf8,
            /// Timestamp indicating the last invocation status transition. For example, last time the
            /// status changed from `invoked` to `suspended`.
            modified_at: MillisSinceEpoch => TimestampMillisecond,
            /// Timestamp indicating when the invocation was inboxed, if ever.
            inboxed_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Timestamp indicating when the invocation was scheduled, if ever.
            scheduled_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// If the invocation was scheduled, indicates the timestamp when the invocation should start.
            scheduled_start_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Timestamp indicating when the invocation first transitioned to running, if ever.
            running_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Timestamp indicating when the invocation was completed, if ever.
            completed_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// For how long the metadata of this invocation, including its result, is retained after completion.
            completion_retention: i64 => DataType::Duration,
            /// For how long the journal is retained after completion.
            journal_retention: i64 => DataType::Duration,
            /// List of completion ids the invocation is awaiting on, if `status = suspended`.
            /// DEPRECATED: use `suspended_waiting_future_json` instead.
            suspended_waiting_for_completions: Option<Vec<u32>> => UInt32List,
            /// List of signals the invocation is awaiting on, if `status = suspended`.
            /// DEPRECATED: use `suspended_waiting_future_json` instead.
            suspended_waiting_for_signals: Option<Vec<u32>> => UInt32List,
            /// Future tree the invocation is suspended on, if `status = suspended`.
            suspended_waiting_future_json: Option<ReString> => DataType::LargeUtf8,
            /// The stage of the invocation's vqueue entry. Choices are 'inbox', 'running',
            /// 'paused', 'suspended', and 'finished'; NULL for a stage this version doesn't know,
            /// or for an invocation without an entry.
            /// Since v1.8.2.
            #[values(Stage::VALUES)]
            stage: Stage => DataType::Utf8,
            /// What the invocation is doing now, the effective status of its vqueue entry, which
            /// also tells its stage. In the inbox: `new`, `scheduled`, `backing-off`, `ready` or
            /// `yielded`; then `running`, `suspended` or `paused`; once finished, its outcome:
            /// `succeeded`, `failed`, `killed` or `cancelled`. NULL if this version can't tell
            /// from the entry's stored stage and status what it is doing, or for an invocation
            /// without an entry; no status name selects such an invocation.
            /// Since v1.8.2.
            #[values(EffectiveStatus::VALUES)]
            effective_status: EffectiveStatus => DataType::Utf8,
            /// Whether the invocation has finished: `status = 'completed'`, which follows its
            /// effective status, or for an invocation without one, its stored status.
            /// Since v1.8.2.
            completed: bool => DataType::Boolean,
            /// When the invocation's vqueue entry entered its current stage, as
            /// `sys_vqueue_entry_status.transitioned_at` shows it: for a finished invocation,
            /// when it finished. NULL for an invocation without an entry.
            /// Since v1.8.2.
            transitioned_at: MillisSinceEpoch => TimestampMillisecond,
        }
        derive [derive_idempotent_ids]
    }
}

/// The most invocation IDs one alternative of a query derives from targets and
/// idempotency keys ([`derive_idempotent_ids`]). Naming several services, handlers,
/// keys, scopes or idempotency keys names their combinations, each with up to six
/// IDs. Above this many, the alternative derives none and reads as it would without.
pub const MAX_IDEMPOTENT_IDS: usize = 1_024;

/// An invocation with an idempotency key has an ID derived from its target and the
/// key ([`InvocationId::idempotent_candidates`]), so a query naming all of them,
/// including a NULL key or scope, reads the statuses by ID instead of scanning:
///
/// ```sql
/// SELECT * FROM sys_invocation_status
/// WHERE target_service_name = 'Greeter' AND target_handler_name = 'greet'
///   AND target_service_key IS NULL AND scope IS NULL AND idempotency_key = 'order-17'
/// ```
///
/// Each combination derives up to six IDs: the unscoped invocations of a service
/// without a key have one of three partition keys, and a workflow's run has an ID
/// derived from the workflow and its key alone. An invocation without an
/// idempotency key has a random ID, so an alternative that admits a NULL
/// idempotency key, or leaves one of the columns unnamed, derives nothing.
fn derive_idempotent_ids(domains: &mut InvocationStatusDomains) -> anyhow::Result<()> {
    let (Some(services), Some(handlers), Some(keys), Some(scopes), Some(idempotency_keys)) = (
        domains.target_service_name.clone().into_values(),
        domains.target_handler_name.clone().into_values(),
        domains.target_service_key.clone().into_values(),
        domains.scope.clone().into_values(),
        domains.idempotency_key.clone().into_values(),
    ) else {
        return Ok(());
    };
    let combinations = [
        services.len(),
        handlers.len(),
        keys.len(),
        scopes.len(),
        idempotency_keys.len(),
    ]
    .into_iter()
    .try_fold(6usize, usize::checked_mul);
    if combinations.is_none_or(|ids| ids > MAX_IDEMPOTENT_IDS) {
        return Ok(());
    }
    let Some(idempotency_keys) = idempotency_keys.into_iter().collect::<Option<Vec<_>>>() else {
        return Ok(());
    };
    let mut ids = Vec::new();
    for scope in &scopes {
        // No stored invocation has a scope that isn't valid.
        let scope = match scope.as_deref().map(Scope::try_non_interned) {
            None => None,
            Some(Ok(scope)) => Some(scope),
            Some(Err(_)) => continue,
        };
        for service in &services {
            for handler in &handlers {
                for key in &keys {
                    for idempotency_key in &idempotency_keys {
                        ids.extend(InvocationId::idempotent_candidates(
                            scope.as_ref(),
                            service,
                            key.as_deref(),
                            handler,
                            idempotency_key,
                        ));
                    }
                }
            }
        }
    }
    domains.id = std::mem::replace(&mut domains.id, Domain::empty()).intersect(Domain::values(ids));
    Ok(())
}
