// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_partition_store::invocation_status_table::InvocationEntry;
use restate_storage_api::protobuf_types::v1::invocation_status_v2::CompletionStatus;
use restate_storage_api::protobuf_types::v1::lazy::InvocationStatusV2Lazy;
use restate_storage_api::protobuf_types::v1::response_result::{ResponseFailure, ResponseResult};
use restate_storage_api::protobuf_types::v1::source::Source;
use restate_types::deployment::DeploymentAffinityPolicy;
use restate_types::errors::ConversionError;
use restate_types::identifiers::{BaseEntryId, InvocationId, WithPartitionKey};
use restate_types::invocation::{ServiceType, TraceId};
use restate_types::vqueues::{EffectiveStatus, Seq};

use crate::invocation_status::schema::{SysInvocationStatusBuilder, SysInvocationStatusRowBuilder};

/// Writes one invocation. The `stage`, `effective_status`, `completed` and
/// `transitioned_at` columns, and `status` and `completion_result`, come from its
/// vqueue `entry`, read with its status when the scan shows one of them
/// ([`SysInvocationStatusBuilder::reads_entries`]), as in V2: NULL stage,
/// effective status and transition time without an entry, and the others falling
/// back to the stored ones without an effective status
/// ([`EffectiveStatus::invocation_status`]).
#[inline]
pub(crate) fn append_invocation_status_row<'a>(
    builder: &mut SysInvocationStatusBuilder,
    invocation_id: InvocationId,
    invocation_status: &'a InvocationStatusV2Lazy<'a>,
    entry: Option<InvocationEntry>,
) -> Result<(), ConversionError> {
    let mut row = builder.row();

    if row.is_partition_key_defined() {
        row.partition_key(invocation_id.partition_key());
    }

    if (row.is_target_service_name_defined()
        || row.is_target_service_key_defined()
        || row.is_target_handler_name_defined()
        || row.is_target_defined()
        || row.is_target_service_ty_defined()
        || row.is_scope_defined())
        && let Some(invocation_target) = invocation_status.invocation_target()?
    {
        if row.is_target_service_name_defined() {
            row.fmt_target_service_name(invocation_target.service_name());
        }
        if row.is_target_service_key_defined()
            && let Some(key) = invocation_target.key()?
        {
            row.target_service_key(key);
        }
        if row.is_target_handler_name_defined() {
            row.target_handler_name(invocation_target.handler_name());
        }
        if row.is_target_defined() {
            row.fmt_target(invocation_target.target_fmt()?);
        }
        if row.is_target_service_ty_defined() {
            row.target_service_ty(match invocation_target.service_ty()? {
                ServiceType::Service => "service",
                ServiceType::VirtualObject => "virtual_object",
                ServiceType::Workflow => "workflow",
            });
        }
        if row.is_scope_defined()
            && let Some(scope) = invocation_target.scope()
        {
            row.scope(scope);
        }
    }

    // Invocation id
    if row.is_id_defined() {
        row.fmt_id(invocation_id);
    }

    if row.is_canonical_id_defined()
        && let Some(seq) = invocation_status.inner.creation_seq
    {
        row.fmt_canonical_id(BaseEntryId::from(invocation_id).canonicalize(Seq::new(seq)));
    }

    if row.is_vqueue_id_defined()
        && let Some(vqueue_id) = invocation_status.vqueue_id()
    {
        row.fmt_vqueue_id(vqueue_id);
    }

    if row.is_limit_key_defined()
        && let Some(limit_key) = invocation_status.limit_key_fmt()
    {
        row.fmt_limit_key(limit_key);
    }

    if row.is_idempotency_key_defined()
        && let Some(key) = invocation_status.idempotency_key()?
    {
        row.idempotency_key(key)
    }

    if (row.is_affinity_deployment_id_defined() || row.is_affinity_policy_defined())
        && let Some(affinity) = invocation_status.deployment_affinity()
    {
        if row.is_affinity_deployment_id_defined() {
            row.fmt_affinity_deployment_id(affinity.deployment_id);
        }
        if row.is_affinity_policy_defined() {
            row.affinity_policy(deployment_affinity_policy_name(affinity.policy));
        }
    }

    if needs_invoked_by(&row) {
        fill_invoked_by(&mut row, invocation_status.source()?)?;
    }

    fill_timestamps(&mut row, invocation_status);

    // Additional invocation metadata
    use restate_storage_api::protobuf_types::v1::invocation_status_v2::Status;
    let state = invocation_status.inner.status();
    let effective = entry.map(|entry| EffectiveStatus::new(entry.stage, entry.status));
    if row.is_stage_defined()
        && let Some(name) = entry.and_then(|entry| entry.stage.name())
    {
        row.stage(name);
    }
    if row.is_effective_status_defined()
        && let Some(name) = effective.and_then(EffectiveStatus::name)
    {
        row.effective_status(name);
    }
    if row.is_transitioned_at_defined()
        && let Some(at) = entry.and_then(|entry| entry.transitioned_at)
    {
        row.transitioned_at(at.as_u64() as i64);
    }
    // The entry tells the status and the result; the stored ones show only
    // without it. The failure itself is only stored.
    let told = effective.filter(|effective| effective.invocation_status().is_some());
    let stored = match state {
        Status::Scheduled => "scheduled",
        Status::Inboxed => "inboxed",
        Status::Invoked => "invoked",
        Status::Paused => "paused",
        Status::Suspended => "suspended",
        Status::Completed => "completed",
        Status::UnknownStatus => return Err(ConversionError::invalid_data_static("status")),
    };
    let public = told
        .and_then(EffectiveStatus::invocation_status)
        .unwrap_or(stored);
    row.status(public);
    if row.is_completed_defined() {
        row.completed(public == "completed");
    }
    if let Some(effective) = told
        && row.is_completion_result_defined()
        && let Some(result) = effective.completion_result()
    {
        row.completion_result(result);
    }
    let stored_result = told.is_none() && row.is_completion_result_defined();
    match state {
        Status::Scheduled => {
            fill_pinned_deployment(&mut row, invocation_status)?;
            if row.is_created_using_restate_version_defined() {
                row.created_using_restate_version(
                    invocation_status.created_using_restate_version()?,
                );
            }
            if row.is_scheduled_start_at_defined()
                && let Some(execution_time) = invocation_status.inner.execution_time
            {
                row.scheduled_start_at(execution_time as i64)
            }
            if row.is_completion_retention_defined() {
                row.completion_retention(
                    invocation_status
                        .completion_retention_duration()?
                        .as_millis() as i64,
                );
            }
            if row.is_journal_retention_defined() {
                row.journal_retention(
                    invocation_status.journal_retention_duration()?.as_millis() as i64
                );
            }
        }
        Status::Inboxed => {
            fill_pinned_deployment(&mut row, invocation_status)?;
            if row.is_created_using_restate_version_defined() {
                row.created_using_restate_version(
                    invocation_status.created_using_restate_version()?,
                );
            }
            if row.is_scheduled_start_at_defined()
                && let Some(execution_time) = invocation_status.inner.execution_time
            {
                row.scheduled_start_at(execution_time as i64)
            }
            if row.is_completion_retention_defined() {
                row.completion_retention(
                    invocation_status
                        .completion_retention_duration()?
                        .as_millis() as i64,
                );
            }
            if row.is_journal_retention_defined() {
                row.journal_retention(
                    invocation_status.journal_retention_duration()?.as_millis() as i64
                );
            }
        }
        Status::Invoked => {
            fill_journal_metadata(&mut row, invocation_status)?;
            fill_in_flight_invocation_metadata(&mut row, invocation_status)?;
        }
        Status::Paused => {
            fill_journal_metadata(&mut row, invocation_status)?;
            fill_in_flight_invocation_metadata(&mut row, invocation_status)?;
        }
        Status::Suspended => {
            if row.is_suspended_waiting_for_completions_defined() {
                row.suspended_waiting_for_completions(
                    invocation_status
                        .inner
                        .waiting_for_completions
                        .iter()
                        .map(|c| Some(*c)),
                );
            }
            if row.is_suspended_waiting_for_signals_defined() {
                // TODO (slinkydeveloper) add support to read signal names, if any
                row.suspended_waiting_for_signals(
                    invocation_status
                        .inner
                        .waiting_for_signal_indexes
                        .iter()
                        .map(|c| Some(*c)),
                );
            }
            if row.is_suspended_waiting_future_json_defined() {
                let awaiting_on_json = serde_json::to_string(&invocation_status.awaiting_on()?)
                    .map_err(|_| {
                        ConversionError::invalid_data_static("suspended_waiting_future_json")
                    })?;
                row.suspended_waiting_future_json(awaiting_on_json);
            }

            fill_journal_metadata(&mut row, invocation_status)?;
            fill_in_flight_invocation_metadata(&mut row, invocation_status)?;
        }
        Status::Completed => {
            fill_journal_metadata(&mut row, invocation_status)?;
            fill_pinned_deployment(&mut row, invocation_status)?;

            if row.is_created_using_restate_version_defined() {
                row.created_using_restate_version(
                    invocation_status.created_using_restate_version()?,
                );
            }
            if row.is_scheduled_start_at_defined()
                && let Some(execution_time) = invocation_status.inner.execution_time
            {
                row.scheduled_start_at(execution_time as i64)
            }
            if row.is_completion_retention_defined() {
                row.completion_retention(
                    invocation_status
                        .completion_retention_duration()?
                        .as_millis() as i64,
                );
            }
            if row.is_journal_retention_defined() {
                row.journal_retention(
                    invocation_status.journal_retention_duration()?.as_millis() as i64
                );
            }

            fill_completion_result(&mut row, invocation_status, stored_result)?;
        }
        Status::UnknownStatus => return Err(ConversionError::invalid_data_static("status")),
    };

    Ok(())
}

/// Fills the completion columns of a completed invocation: `completion_result` too if
/// `stored_result`, that is if it isn't taken from the invocation's vqueue entry.
fn fill_completion_result(
    row: &mut SysInvocationStatusRowBuilder,
    status: &InvocationStatusV2Lazy,
    stored_result: bool,
) -> Result<(), ConversionError> {
    if !stored_result
        && !row.is_completion_failure_defined()
        && !row.is_completion_failure_code_defined()
    {
        return Ok(());
    }

    let (code, message) = match status.output_blob()? {
        Some(blob) => {
            let completion_status =
                CompletionStatus::try_from(blob.completion_status).map_err(|err| {
                    ConversionError::unexpected_enum_variant("completion_status", err.0)
                })?;
            match completion_status {
                CompletionStatus::Success => {
                    if stored_result {
                        row.completion_result("success");
                    }
                    return Ok(());
                }
                CompletionStatus::Failure => {
                    let code = blob.failure_status_code();
                    if row.is_completion_failure_defined() {
                        match blob.failure_message.as_deref() {
                            Some(message) if !message.is_empty() => {
                                row.fmt_completion_failure(format_args!("[{code}] {message}"))
                            }
                            _ => row.fmt_completion_failure(format_args!("[{code}]")),
                        }
                    }
                    (code, None)
                }
            }
        }
        // The result is embedded in statuses written without the blob table
        None => match status.response_result()? {
            ResponseResult::ResponseSuccess(_) => {
                if stored_result {
                    row.completion_result("success");
                }
                return Ok(());
            }
            ResponseResult::ResponseFailure(ResponseFailure {
                failure_code,
                failure_message,
                ..
            }) => (failure_code, Some(failure_message)),
        },
    };
    if stored_result {
        row.completion_result("failure");
    }
    if let Some(message) = message
        && row.is_completion_failure_defined()
    {
        let message = str::from_utf8(message.as_ref())
            .map_err(|_| ConversionError::invalid_data_static("failure_message"))?;
        row.fmt_completion_failure(format_args!("[{code}] {message}"));
    }
    if row.is_completion_failure_code_defined() {
        row.completion_failure_code(code);
    }
    Ok(())
}

fn fill_in_flight_invocation_metadata(
    row: &mut SysInvocationStatusRowBuilder,
    status: &InvocationStatusV2Lazy,
) -> Result<(), ConversionError> {
    if row.is_created_using_restate_version_defined() {
        row.created_using_restate_version(status.created_using_restate_version()?);
    }
    // journal_metadata and stats are filled by other functions
    fill_pinned_deployment(row, status)?;
    if row.is_scheduled_start_at_defined()
        && let Some(execution_time) = status.inner.execution_time
    {
        row.scheduled_start_at(execution_time as i64)
    }
    if row.is_completion_retention_defined() {
        row.completion_retention(status.completion_retention_duration()?.as_millis() as i64);
    }
    if row.is_journal_retention_defined() {
        row.journal_retention(status.journal_retention_duration()?.as_millis() as i64);
    }

    Ok(())
}

fn fill_pinned_deployment(
    row: &mut SysInvocationStatusRowBuilder,
    status: &InvocationStatusV2Lazy,
) -> Result<(), ConversionError> {
    if row.is_pinned_deployment_id_defined()
        && let Some(deployment_id) = status.deployment_id()?
    {
        row.fmt_pinned_deployment_id(deployment_id);
    }
    if row.is_pinned_service_protocol_version_defined()
        && let Some(service_protocol_version) = status.service_protocol_version()?
    {
        row.pinned_service_protocol_version(service_protocol_version.as_repr().unsigned_abs());
    }

    Ok(())
}

fn deployment_affinity_policy_name(policy: DeploymentAffinityPolicy) -> &'static str {
    match policy {
        DeploymentAffinityPolicy::Preferred => "preferred",
        DeploymentAffinityPolicy::Required => "required",
    }
}

fn needs_invoked_by(row: &SysInvocationStatusRowBuilder) -> bool {
    row.is_invoked_by_defined()
        || row.is_invoked_by_service_name_defined()
        || row.is_invoked_by_id_defined()
        || row.is_invoked_by_target_defined()
        || row.is_invoked_by_subscription_id_defined()
        || row.is_restarted_from_defined()
}

#[inline]
fn fill_invoked_by(
    row: &mut SysInvocationStatusRowBuilder,
    source: Source,
) -> Result<(), ConversionError> {
    match source {
        Source::Service(service) => {
            row.invoked_by("service");
            if row.is_invoked_by_service_name_defined() || row.is_invoked_by_target_defined() {
                let invocation_target = service.invocation_target()?;

                if row.is_invoked_by_service_name_defined() {
                    row.invoked_by_service_name(invocation_target.service_name());
                }

                if row.is_invoked_by_target_defined() {
                    row.fmt_invoked_by_target(invocation_target.target_fmt()?);
                }
            }
            if row.is_invoked_by_id_defined() {
                row.fmt_invoked_by_id(service.invocation_id()?);
            }
        }
        Source::Ingress(_) => {
            row.invoked_by("ingress");
        }
        Source::Internal(()) => {
            row.invoked_by("restate");
        }
        Source::Subscription(subscription) => {
            row.invoked_by("subscription");
            if row.is_invoked_by_subscription_id_defined() {
                row.fmt_invoked_by_subscription_id(subscription.subscription_id()?)
            }
        }
        Source::RestartAsNew(restart_as_new) => {
            row.invoked_by("restart_as_new");
            if row.is_restarted_from_defined() {
                row.fmt_restarted_from(restart_as_new.invocation_id()?)
            }
        }
        Source::Ingestion(_) => {
            row.invoked_by("ingress_ingestion");
        }
    }

    Ok(())
}

#[inline]
fn fill_timestamps(row: &mut SysInvocationStatusRowBuilder, status: &InvocationStatusV2Lazy) {
    row.created_at(status.inner.creation_time as i64);
    row.modified_at(status.inner.modification_time as i64);
    if let Some(inboxed_at) = status.inner.inboxed_transition_time {
        row.inboxed_at(inboxed_at as i64);
    }
    if let Some(scheduled_at) = status.inner.scheduled_transition_time {
        row.scheduled_at(scheduled_at as i64);
    }
    if let Some(running_at) = status.inner.running_transition_time {
        row.running_at(running_at as i64);
    }
    if let Some(completed_at) = status.inner.completed_transition_time {
        row.completed_at(completed_at as i64);
    }
}

#[inline]
fn fill_journal_metadata(
    row: &mut SysInvocationStatusRowBuilder,
    status: &InvocationStatusV2Lazy,
) -> Result<(), ConversionError> {
    if row.is_trace_id_defined() {
        let tid = status.trace_id()?;
        if tid != TraceId::INVALID {
            row.fmt_trace_id(tid);
        }
    }
    if row.is_journal_size_defined() {
        row.journal_size(status.inner.journal_length);
    }
    if row.is_journal_commands_size_defined() {
        row.journal_commands_size(status.inner.commands);
    }

    Ok(())
}
