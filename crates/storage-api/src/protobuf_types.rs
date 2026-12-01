// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::{Buf, BytesMut};

use restate_types::SemanticRestateVersion;
use restate_types::errors::ConversionError;
use restate_types::storage::{StorageCodec, StorageDecode, StorageDecodeError, StorageEncode};

use crate::StorageError;

/// Marker trait to specify the Protobuf equivalent of a user facing type
pub trait PartitionStoreProtobufValue: Sized {
    type ProtobufType: From<Self> + TryInto<Self> + prost::Message + Default;

    /// Helper to use StorageCodec::decode
    fn decode<B: Buf>(buf: &mut B) -> Result<Self, StorageError>
    where
        <<Self as PartitionStoreProtobufValue>::ProtobufType as TryInto<Self>>::Error:
            Into<anyhow::Error>,
    {
        StorageCodec::decode::<ProtobufStorageWrapper<Self::ProtobufType>, _>(buf)
            .map_err(|err| StorageError::Conversion(err.into()))
            .and_then(|v| {
                v.0.try_into()
                    .map_err(|e| StorageError::Conversion(e.into()))
            })
    }
}

impl PartitionStoreProtobufValue for SemanticRestateVersion {
    type ProtobufType = crate::protobuf_types::v1::RestateVersion;
}

pub struct ProtobufStorageWrapper<T>(pub T);

impl<T: prost::Message + 'static> StorageEncode for ProtobufStorageWrapper<T> {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), restate_types::storage::StorageEncodeError> {
        T::encode(&self.0, buf)
            .map_err(|err| restate_types::storage::StorageEncodeError::EncodeValue(err.into()))
    }

    fn default_codec(&self) -> restate_types::storage::StorageCodecKind {
        restate_types::storage::StorageCodecKind::Protobuf
    }
}

impl<T: prost::Message + Default> StorageDecode for ProtobufStorageWrapper<T> {
    fn decode<B: Buf>(
        buf: B,
        kind: restate_types::storage::StorageCodecKind,
    ) -> Result<Self, StorageDecodeError>
    where
        Self: Sized,
    {
        match kind {
            restate_types::storage::StorageCodecKind::Protobuf => {
                Ok(ProtobufStorageWrapper(T::decode(buf).map_err(|err| {
                    StorageDecodeError::DecodeValue(err.into())
                })?))
            }
            codec => Err(StorageDecodeError::UnsupportedCodecKind(codec)),
        }
    }
}

impl From<ConversionError> for StorageError {
    fn from(value: ConversionError) -> Self {
        StorageError::Conversion(value.into())
    }
}

pub mod v1 {
    #![allow(clippy::enum_variant_names)]
    #![allow(clippy::large_enum_variant)]

    include!(concat!(
        env!("OUT_DIR"),
        "/dev.restate.storage.domain.v1.rs"
    ));

    pub mod pb_conversion {
        use std::collections::BTreeSet;
        use std::str::FromStr;
        use std::sync::Arc;

        use anyhow::anyhow;
        use bytes::{Buf, Bytes};
        use bytestring::ByteString;

        use restate_types::blob::BlobId;
        use restate_types::deployment::PinnedDeployment;
        use restate_types::errors::InvocationError;
        use restate_types::identifiers::{
            PartitionProcessorRpcRequestId, WithInvocationId, WithPartitionKey,
        };
        use restate_types::invocation::{InvocationTermination, TerminationFlavor};
        use restate_types::journal::enriched::AwakeableEnrichmentResult;
        use restate_types::journal_v2::raw::RawNotificationResultVariant;
        use restate_types::journal_v2::{
            CombinatorType, EntryMetadata, NotificationId, SignalId, UnresolvedFuture,
        };
        use restate_types::logs::Lsn;
        use restate_types::service_protocol::ServiceProtocolVersion;
        use restate_types::time::MillisSinceEpoch;
        use restate_types::vqueues::{Seq, VQueueId};
        use restate_types::{GenerationalNodeId, LimitKey, Scope, journal_v2};
        use restate_util_string::RestateString;

        use crate::journal_table_v2::{RawEntryMetadata, StoredContent};

        use super::dedup_sequence_number::Variant;
        use super::enriched_entry_header::{
            AttachInvocation, Awakeable, BackgroundCall, CancelInvocation, ClearAllState,
            ClearState, CompleteAwakeable, CompletePromise, Custom, GetCallInvocationId,
            GetInvocationOutput, GetPromise, GetState, GetStateKeys, Input, Invoke, Output,
            PeekPromise, SetState, SideEffect, Sleep,
        };
        use super::entry::EntryType;
        use super::journal_entry::completion_result::{Empty, Failure, Success};
        use super::journal_entry::{CompletionResult, Kind, completion_result};
        use super::outbox_message::{
            OutboxCancel, OutboxKill, OutboxServiceInvocation, OutboxServiceInvocationResponse,
        };
        use super::service_invocation_response_sink::{Ingress, PartitionProcessor, ResponseSink};
        use super::{
            BackgroundCallResolutionResult, DedupSequenceNumber, Duration, EnrichedEntryHeader,
            Entry, EntryLite, EntryResult, EpochSequenceNumber, FailureMetadata, Header,
            IdempotencyId, InboxEntry, InvocationId, InvocationResolutionResult,
            InvocationStatusV2, InvocationTarget, InvocationV2Lite, JournalCompletionTarget,
            JournalEntry, JournalEntryIndex, JournalMeta, KvPair, OutboxMessage,
            PartitionDurability, Promise, RelatedBlob, ResponseResult, RestateVersion,
            SequenceNumber, ServiceId, ServiceInvocation, ServiceInvocationResponseSink, Source,
            SpanContext, SpanRelation, StateMutation, SubmitNotificationSink, Timer,
            VirtualObjectStatus, enriched_entry_header, entry, entry_result, inbox_entry,
            invocation_resolution_result, invocation_status_v2, invocation_target, journal_entry,
            outbox_message, promise, response_result, source, span_relation,
            submit_notification_sink, timer, virtual_object_status,
        };
        use crate::invocation_status_table::{
            self, PreFlightInvocationArgument, PreFlightInvocationInput,
            PreFlightInvocationJournal, ResponseResultRef,
        };
        use crate::protobuf_types::ConversionError;
        use crate::protobuf_types::v1::invocation_status_v2::{
            CompletionStatus, Output as CompletedOutput, OutputBlob,
        };
        use crate::protobuf_types::v1::source::IngestionSource;
        use crate::protobuf_types::v1::{
            Future, NotificationEntryIndex, NotificationResultVariant,
            response_result::ResponseFailure, response_result::ResponseSuccess,
        };

        impl TryFrom<VirtualObjectStatus> for crate::service_status_table::VirtualObjectStatus {
            type Error = ConversionError;

            fn try_from(value: VirtualObjectStatus) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .status
                        .ok_or_else(|| ConversionError::missing_field("status"))?
                    {
                        virtual_object_status::Status::Locked(locked) => {
                            crate::service_status_table::VirtualObjectStatus::Locked(
                                restate_types::identifiers::InvocationId::try_from(
                                    locked.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                            )
                        }
                    },
                )
            }
        }

        impl From<crate::service_status_table::VirtualObjectStatus> for VirtualObjectStatus {
            fn from(value: crate::service_status_table::VirtualObjectStatus) -> Self {
                match value {
                    crate::service_status_table::VirtualObjectStatus::Locked(invocation_id) => {
                        VirtualObjectStatus {
                            status: Some(virtual_object_status::Status::Locked(
                                virtual_object_status::Locked {
                                    invocation_id: Some(invocation_id.into()),
                                },
                            )),
                        }
                    }
                    crate::service_status_table::VirtualObjectStatus::Unlocked => {
                        unreachable!("Nothing should be stored for unlocked")
                    }
                }
            }
        }

        impl From<restate_types::identifiers::InvocationId> for InvocationId {
            fn from(value: restate_types::identifiers::InvocationId) -> Self {
                InvocationId {
                    partition_key: value.partition_key(),
                    invocation_uuid: value.invocation_uuid().to_bytes().to_vec().into(),
                }
            }
        }

        impl TryFrom<InvocationId> for restate_types::identifiers::InvocationId {
            type Error = ConversionError;

            fn try_from(value: InvocationId) -> Result<Self, ConversionError> {
                Ok(restate_types::identifiers::InvocationId::from_parts(
                    value.partition_key,
                    try_bytes_into_invocation_uuid(value.invocation_uuid)?,
                ))
            }
        }

        impl TryFrom<&InvocationId> for restate_types::identifiers::InvocationId {
            type Error = ConversionError;

            fn try_from(value: &InvocationId) -> Result<Self, ConversionError> {
                Ok(restate_types::identifiers::InvocationId::from_parts(
                    value.partition_key,
                    try_bytes_into_invocation_uuid(&value.invocation_uuid)?,
                ))
            }
        }

        impl From<restate_types::identifiers::IdempotencyId> for IdempotencyId {
            fn from(value: restate_types::identifiers::IdempotencyId) -> Self {
                IdempotencyId {
                    service_name: value.service_name.into(),
                    service_key: value.service_key.map(Into::into),
                    handler_name: value.service_handler.into(),
                    idempotency_key: value.idempotency_key.into(),
                    scope: value.scope.map(|s| s.to_string()),
                }
            }
        }

        impl TryFrom<IdempotencyId> for restate_types::identifiers::IdempotencyId {
            type Error = ConversionError;

            fn try_from(value: IdempotencyId) -> Result<Self, ConversionError> {
                let scope = value
                    .scope
                    .map(|scope| Scope::try_new(&scope))
                    .transpose()
                    .map_err(ConversionError::invalid_data)?;
                Ok(restate_types::identifiers::IdempotencyId::new(
                    value.service_name.into(),
                    value.service_key.map(Into::into),
                    value.handler_name.into(),
                    value.idempotency_key.into(),
                    scope,
                ))
            }
        }

        impl From<restate_types::invocation::JournalCompletionTarget> for JournalCompletionTarget {
            fn from(value: restate_types::invocation::JournalCompletionTarget) -> Self {
                Self {
                    partition_key: value.partition_key(),
                    invocation_uuid: value
                        .invocation_id()
                        .invocation_uuid()
                        .to_bytes()
                        .to_vec()
                        .into(),
                    entry_index: value.caller_completion_id,
                }
            }
        }

        impl TryFrom<JournalCompletionTarget> for restate_types::invocation::JournalCompletionTarget {
            type Error = ConversionError;

            fn try_from(value: JournalCompletionTarget) -> Result<Self, ConversionError> {
                Ok(
                    restate_types::invocation::JournalCompletionTarget::from_parts(
                        restate_types::identifiers::InvocationId::from_parts(
                            value.partition_key,
                            try_bytes_into_invocation_uuid(value.invocation_uuid)?,
                        ),
                        value.entry_index,
                    ),
                )
            }
        }

        impl From<restate_types::journal::EntryResult> for EntryResult {
            fn from(value: restate_types::journal::EntryResult) -> Self {
                match value {
                    restate_types::journal::EntryResult::Success(s) => EntryResult {
                        result: Some(entry_result::Result::Value(s)),
                    },
                    restate_types::journal::EntryResult::Failure(code, message) => EntryResult {
                        result: Some(entry_result::Result::Failure(entry_result::Failure {
                            error_code: code.into(),
                            message: message.into_bytes(),
                            metadata: vec![],
                        })),
                    },
                }
            }
        }

        impl TryFrom<EntryResult> for restate_types::journal::EntryResult {
            type Error = ConversionError;

            fn try_from(value: EntryResult) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .result
                        .ok_or_else(|| ConversionError::missing_field("result"))?
                    {
                        entry_result::Result::Value(s) => {
                            restate_types::journal::EntryResult::Success(s)
                        }
                        entry_result::Result::Failure(entry_result::Failure {
                            error_code,
                            message,
                            metadata: _, // unsupported in old protocol
                        }) => restate_types::journal::EntryResult::Failure(
                            error_code.into(),
                            ByteString::try_from(message).map_err(ConversionError::invalid_data)?,
                        ),
                    },
                )
            }
        }

        impl TryFrom<super::ExplicitRecoverySignal> for crate::explicit_recovery_table::StoredSignal {
            type Error = ConversionError;

            fn try_from(value: super::ExplicitRecoverySignal) -> Result<Self, ConversionError> {
                use super::explicit_recovery_signal::Result as PbResult;
                Ok(Self(match value.result {
                    None | Some(PbResult::Void(_)) => journal_v2::SignalResult::Void,
                    Some(PbResult::Value(value)) => journal_v2::SignalResult::Success(value),
                    Some(PbResult::Failure(failure)) => {
                        journal_v2::SignalResult::Failure(journal_v2::Failure {
                            code: failure.error_code.into(),
                            message: ByteString::try_from(failure.message)
                                .map_err(ConversionError::invalid_data)?,
                            metadata: failure.metadata.into_iter().map(Into::into).collect(),
                        })
                    }
                }))
            }
        }

        impl From<crate::explicit_recovery_table::StoredSignal> for super::ExplicitRecoverySignal {
            fn from(value: crate::explicit_recovery_table::StoredSignal) -> Self {
                use super::explicit_recovery_signal::Result as PbResult;
                Self {
                    result: Some(match value.0 {
                        journal_v2::SignalResult::Void => PbResult::Void(true),
                        journal_v2::SignalResult::Success(value) => PbResult::Value(value),
                        journal_v2::SignalResult::Failure(failure) => {
                            PbResult::Failure(super::entry_result::Failure {
                                error_code: failure.code.into(),
                                message: failure.message.into_bytes(),
                                metadata: failure.metadata.into_iter().map(Into::into).collect(),
                            })
                        }
                    }),
                }
            }
        }

        impl From<FailureMetadata> for journal_v2::FailureMetadata {
            fn from(value: FailureMetadata) -> Self {
                Self {
                    key: value.key.into(),
                    value: value.value.into(),
                }
            }
        }

        impl From<journal_v2::FailureMetadata> for FailureMetadata {
            fn from(value: journal_v2::FailureMetadata) -> Self {
                Self {
                    key: value.key.into(),
                    value: value.value.into(),
                }
            }
        }

        impl From<crate::promise_table::PromiseResult> for EntryResult {
            fn from(value: crate::promise_table::PromiseResult) -> Self {
                match value {
                    crate::promise_table::PromiseResult::Success(s) => EntryResult {
                        result: Some(entry_result::Result::Value(s)),
                    },
                    crate::promise_table::PromiseResult::Failure(code, message, metadata) => {
                        EntryResult {
                            result: Some(entry_result::Result::Failure(entry_result::Failure {
                                error_code: code.into(),
                                message: message.into_bytes(),
                                metadata: metadata.into_iter().map(Into::into).collect(),
                            })),
                        }
                    }
                }
            }
        }

        impl TryFrom<EntryResult> for crate::promise_table::PromiseResult {
            type Error = ConversionError;

            fn try_from(value: EntryResult) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .result
                        .ok_or_else(|| ConversionError::missing_field("result"))?
                    {
                        entry_result::Result::Value(s) => {
                            crate::promise_table::PromiseResult::Success(s)
                        }
                        entry_result::Result::Failure(entry_result::Failure {
                            error_code,
                            message,
                            metadata,
                        }) => crate::promise_table::PromiseResult::Failure(
                            error_code.into(),
                            ByteString::try_from(message).map_err(ConversionError::invalid_data)?,
                            metadata.into_iter().map(Into::into).collect(),
                        ),
                    },
                )
            }
        }

        // Little macro to try conversion or fail
        macro_rules! expect_or_fail {
            ($field:ident) => {
                $field.ok_or_else(|| ConversionError::missing_field(stringify!($field)))
            };
        }
        pub(super) use expect_or_fail;

        impl TryFrom<InvocationStatusV2> for crate::invocation_status_table::InvocationStatus {
            type Error = ConversionError;

            fn try_from(value: InvocationStatusV2) -> Result<Self, ConversionError> {
                let InvocationStatusV2 {
                    status,
                    vqueue_id,
                    limit_key,
                    invocation_target,
                    source,
                    span_context,
                    creation_time,
                    created_using_restate_version,
                    modification_time,
                    response_sinks,
                    inboxed_transition_time,
                    scheduled_transition_time,
                    running_transition_time,
                    completed_transition_time,
                    argument,
                    headers,
                    execution_time,
                    completion_retention_duration,
                    journal_retention_duration,
                    idempotency_key,
                    inbox_sequence_number,
                    journal_length,
                    commands,
                    deployment_id,
                    service_protocol_version,
                    random_seed,
                    creation_seq,
                    waiting_for_completions,
                    waiting_for_signal_indexes,
                    waiting_for_signal_names,
                    nested_futures,
                    combinator_type,
                    output,
                    hotfix_apply_cancellation_after_deployment_is_pinned,
                    explicit_recovery,
                    er_attempt,
                    er_next_result_id,
                    er_cancelled,
                    er_forwarded_notifications,
                    er_attempt_cause,
                    er_attempt_running,
                    er_awaited_recorded_results,
                } = value;

                let invocation_target = expect_or_fail!(invocation_target)?.try_into()?;
                let vqueue_id = vqueue_id.map(|buf| VQueueId::from_raw_bytes(&mut buf.as_ref()));
                let creation_seq = creation_seq.map(Seq::new);
                // On the explicit recovery family, deployment_id is its pinned deployment, with
                // no protocol version: take it, so it is not read as the regular pinned one.
                let mut deployment_id = deployment_id;
                let explicit_recovery = if explicit_recovery {
                    let cause = er_attempt_cause.map(TryInto::try_into).transpose()?;
                    let attempt_status = if er_attempt_running {
                        crate::invocation_status_table::ExplicitRecoveryAttemptStatus::Running {
                            cause: cause.ok_or_else(|| {
                                ConversionError::invalid_data_static("er_attempt_cause")
                            })?,
                        }
                    } else {
                        crate::invocation_status_table::ExplicitRecoveryAttemptStatus::NotRunning {
                            next_cause: cause,
                        }
                    };
                    let awaited_recorded_results = er_awaited_recorded_results
                        .into_iter()
                        .map(|(result_id, level)| {
                            let result_id =
                                std::num::NonZeroU32::new(result_id).ok_or_else(|| {
                                    ConversionError::invalid_data_static(
                                        "er_awaited_recorded_results",
                                    )
                                })?;
                            let level = match invocation_status_v2::ErRecordLevel::try_from(level) {
                                Ok(invocation_status_v2::ErRecordLevel::Summary) => {
                                    restate_types::journal_events::RecordLevel::Summary
                                }
                                Ok(invocation_status_v2::ErRecordLevel::Full) => {
                                    restate_types::journal_events::RecordLevel::Full
                                }
                                _ => {
                                    return Err(ConversionError::invalid_data_static(
                                        "er_awaited_recorded_results",
                                    ));
                                }
                            };
                            Ok((result_id, level))
                        })
                        .collect::<Result<_, ConversionError>>()?;
                    Some(crate::invocation_status_table::ExplicitRecoveryStatus {
                        pinned_deployment_id: deployment_id
                            .take()
                            .map(|id| id.parse())
                            .transpose()
                            .map_err(ConversionError::invalid_data)?,
                        attempt: er_attempt,
                        next_result_id: std::num::NonZeroU32::new(er_next_result_id).ok_or_else(
                            || ConversionError::invalid_data_static("er_next_result_id"),
                        )?,
                        cancelled: er_cancelled,
                        forwarded_notifications: er_forwarded_notifications,
                        attempt_status,
                        awaited_recorded_results,
                    })
                } else {
                    None
                };

                let limit_key = LimitKey::from_str(&limit_key).expect("valid limit key format");
                let created_using_restate_version =
                    restate_version_from_pb(created_using_restate_version);
                let timestamps = crate::invocation_status_table::StatusTimestamps::new(
                    MillisSinceEpoch::new(creation_time),
                    MillisSinceEpoch::new(modification_time),
                    inboxed_transition_time.map(MillisSinceEpoch::new),
                    scheduled_transition_time.map(MillisSinceEpoch::new),
                    running_transition_time.map(MillisSinceEpoch::new),
                    completed_transition_time.map(MillisSinceEpoch::new),
                );
                let source = expect_or_fail!(source)?.try_into()?;
                let response_sinks = response_sinks
                    .into_iter()
                    .map(|s| {
                        Option::<
                            restate_types::invocation::ServiceInvocationResponseSink,
                        >::try_from(s)
                            .transpose()
                            .ok_or_else(|| ConversionError::missing_field("response_sink"))?
                    })
                    .collect::<Result<BTreeSet<_>, _>>()?;
                let headers = headers
                    .into_iter()
                    .map(restate_types::invocation::Header::try_from)
                    .collect::<Result<Vec<_>, ConversionError>>()?;

                match status.try_into().unwrap_or_default() {
                    invocation_status_v2::Status::Scheduled => {
                        // The discriminant for input/journal here is the argument presence/absence
                        // (that's a proto optional field!)
                        let input = if let Some(argument) = argument {
                            PreFlightInvocationArgument::Input(PreFlightInvocationInput {
                                argument,
                                headers,
                                span_context: span_context_or_empty(span_context)?,
                            })
                        } else {
                            PreFlightInvocationArgument::Journal(PreFlightInvocationJournal {
                                journal_metadata: crate::invocation_status_table::JournalMetadata {
                                    length: journal_length,
                                    commands,
                                    span_context: span_context_or_empty(span_context)?,
                                },
                                pinned_deployment: derive_pinned_deployment(
                                    deployment_id,
                                    service_protocol_version,
                                )?,
                            })
                        };

                        Ok(crate::invocation_status_table::InvocationStatus::Scheduled(
                            crate::invocation_status_table::ScheduledInvocation {
                                metadata:
                                    crate::invocation_status_table::PreFlightInvocationMetadata {
                                        vqueue_id,
                                        limit_key,
                                        response_sinks,
                                        timestamps,
                                        invocation_target,
                                        created_using_restate_version,
                                        source,
                                        input,
                                        execution_time: execution_time.map(MillisSinceEpoch::new),
                                        completion_retention_duration:
                                            completion_retention_duration
                                                .unwrap_or_default()
                                                .try_into()?,
                                        journal_retention_duration: journal_retention_duration
                                            .unwrap_or_default()
                                            .try_into()?,
                                        idempotency_key: idempotency_key.map(ByteString::from),
                                        random_seed,
                                        creation_seq,
                                        explicit_recovery,
                                    },
                            },
                        ))
                    }
                    invocation_status_v2::Status::Inboxed => {
                        // The discriminant for input/journal here is the argument presence/absence
                        // (that's a proto optional field!)
                        let input = if let Some(argument) = argument {
                            PreFlightInvocationArgument::Input(PreFlightInvocationInput {
                                argument,
                                headers,
                                span_context: span_context_or_empty(span_context)?,
                            })
                        } else {
                            PreFlightInvocationArgument::Journal(PreFlightInvocationJournal {
                                journal_metadata: crate::invocation_status_table::JournalMetadata {
                                    length: journal_length,
                                    commands,
                                    span_context: span_context_or_empty(span_context)?,
                                },
                                pinned_deployment: derive_pinned_deployment(
                                    deployment_id,
                                    service_protocol_version,
                                )?,
                            })
                        };

                        Ok(crate::invocation_status_table::InvocationStatus::Inboxed(
                            crate::invocation_status_table::InboxedInvocation {
                                inbox_sequence_number: expect_or_fail!(inbox_sequence_number)?,
                                metadata:
                                    crate::invocation_status_table::PreFlightInvocationMetadata {
                                        vqueue_id,
                                        limit_key,
                                        response_sinks,
                                        timestamps,
                                        invocation_target,
                                        created_using_restate_version,
                                        source,
                                        input,
                                        execution_time: execution_time.map(MillisSinceEpoch::new),
                                        completion_retention_duration:
                                            completion_retention_duration
                                                .unwrap_or_default()
                                                .try_into()?,
                                        journal_retention_duration: journal_retention_duration
                                            .unwrap_or_default()
                                            .try_into()?,
                                        idempotency_key: idempotency_key.map(ByteString::from),
                                        random_seed,
                                        creation_seq,
                                        explicit_recovery,
                                    },
                            },
                        ))
                    }
                    invocation_status_v2::Status::Invoked => {
                        Ok(crate::invocation_status_table::InvocationStatus::Invoked(
                            crate::invocation_status_table::InFlightInvocationMetadata {
                                vqueue_id,
                                limit_key,
                                response_sinks,
                                timestamps,
                                invocation_target,
                                created_using_restate_version,
                                journal_metadata: crate::invocation_status_table::JournalMetadata {
                                    length: journal_length,
                                    commands,
                                    span_context: span_context_or_empty(span_context)?,
                                },
                                pinned_deployment: derive_pinned_deployment(
                                    deployment_id,
                                    service_protocol_version,
                                )?,
                                source,
                                execution_time: execution_time.map(MillisSinceEpoch::new),
                                completion_retention_duration: completion_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                journal_retention_duration: journal_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                idempotency_key: idempotency_key.map(ByteString::from),
                                hotfix_apply_cancellation_after_deployment_is_pinned,
                                random_seed,
                                creation_seq,
                                explicit_recovery,
                            },
                        ))
                    }
                    invocation_status_v2::Status::Suspended => {
                        let awaiting_on = Future {
                            waiting_completions: waiting_for_completions,
                            waiting_signals: waiting_for_signal_indexes,
                            waiting_named_signals: waiting_for_signal_names,
                            combinator_type,
                            nested_futures,
                        };
                        // A suspended explicit recovery invocation waits on nothing in
                        // particular: anything that arrives wakes it, so its future is empty.
                        let awaiting_on = if explicit_recovery.is_some()
                            && awaiting_on.waiting_completions.is_empty()
                            && awaiting_on.waiting_signals.is_empty()
                            && awaiting_on.waiting_named_signals.is_empty()
                            && awaiting_on.nested_futures.is_empty()
                        {
                            UnresolvedFuture::unknown_from_iter(std::iter::empty::<
                                restate_types::journal_v2::NotificationId,
                            >())
                        } else {
                            awaiting_on.try_into()?
                        };

                        Ok(
                            crate::invocation_status_table::InvocationStatus::Suspended {
                                metadata:
                                    crate::invocation_status_table::InFlightInvocationMetadata {
                                        vqueue_id,
                                        limit_key,
                                        response_sinks,
                                        timestamps,
                                        invocation_target,
                                        created_using_restate_version,
                                        journal_metadata:
                                            crate::invocation_status_table::JournalMetadata {
                                                length: journal_length,
                                                commands,
                                                span_context: span_context_or_empty(span_context)?,
                                            },
                                        pinned_deployment: derive_pinned_deployment(
                                            deployment_id,
                                            service_protocol_version,
                                        )?,
                                        source,
                                        execution_time: execution_time.map(MillisSinceEpoch::new),
                                        completion_retention_duration:
                                            completion_retention_duration
                                                .unwrap_or_default()
                                                .try_into()?,
                                        journal_retention_duration: journal_retention_duration
                                            .unwrap_or_default()
                                            .try_into()?,
                                        idempotency_key: idempotency_key.map(ByteString::from),
                                        hotfix_apply_cancellation_after_deployment_is_pinned,
                                        random_seed,
                                        creation_seq,
                                        explicit_recovery,
                                    },
                                awaiting_on,
                            },
                        )
                    }
                    invocation_status_v2::Status::Paused => {
                        Ok(crate::invocation_status_table::InvocationStatus::Paused(
                            crate::invocation_status_table::InFlightInvocationMetadata {
                                vqueue_id,
                                limit_key,
                                response_sinks,
                                timestamps,
                                invocation_target,
                                created_using_restate_version,
                                journal_metadata: crate::invocation_status_table::JournalMetadata {
                                    length: journal_length,
                                    commands,
                                    span_context: span_context_or_empty(span_context)?,
                                },
                                pinned_deployment: derive_pinned_deployment(
                                    deployment_id,
                                    service_protocol_version,
                                )?,
                                source,
                                execution_time: execution_time.map(MillisSinceEpoch::new),
                                completion_retention_duration: completion_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                journal_retention_duration: journal_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                idempotency_key: idempotency_key.map(ByteString::from),
                                hotfix_apply_cancellation_after_deployment_is_pinned,
                                random_seed,
                                creation_seq,
                                explicit_recovery,
                            },
                        ))
                    }
                    invocation_status_v2::Status::Completed => {
                        let response_result = ResponseResultRef::create(output)?;

                        Ok(crate::invocation_status_table::InvocationStatus::Completed(
                            crate::invocation_status_table::CompletedInvocation {
                                vqueue_id,
                                limit_key,
                                timestamps,
                                invocation_target,
                                created_using_restate_version,
                                source,
                                execution_time: execution_time.map(MillisSinceEpoch::new),
                                idempotency_key: idempotency_key.map(ByteString::from),
                                response_result,
                                completion_retention_duration: completion_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                journal_retention_duration: journal_retention_duration
                                    .unwrap_or_default()
                                    .try_into()?,
                                journal_metadata: crate::invocation_status_table::JournalMetadata {
                                    length: journal_length,
                                    commands,
                                    span_context: span_context_or_empty(span_context)?,
                                },
                                pinned_deployment: derive_pinned_deployment(
                                    deployment_id,
                                    service_protocol_version,
                                )?,
                                random_seed,
                                creation_seq,
                                explicit_recovery,
                            },
                        ))
                    }
                    invocation_status_v2::Status::UnknownStatus => Err(
                        ConversionError::unexpected_enum_variant("status", value.status),
                    ),
                }
            }
        }

        impl From<crate::invocation_status_table::InvocationStatus> for InvocationStatusV2 {
            fn from(mut value: crate::invocation_status_table::InvocationStatus) -> Self {
                let explicit_recovery = value.explicit_recovery_mut().map(std::mem::take);
                let mut status = Self::from_status_without_explicit_recovery(value);
                if let Some(explicit_recovery_status) = explicit_recovery {
                    status.set_explicit_recovery(explicit_recovery_status);
                }
                status
            }
        }

        impl From<restate_types::journal_events::AttemptCause> for invocation_status_v2::ErAttemptCause {
            fn from(value: restate_types::journal_events::AttemptCause) -> Self {
                use invocation_status_v2::er_attempt_cause::{Cause, Empty};
                use restate_types::journal_events::{AttemptCause, WokenBy};

                Self {
                    cause: Some(match value {
                        AttemptCause::First => Cause::First(Empty {}),
                        AttemptCause::Retry => Cause::Retry(Empty {}),
                        AttemptCause::Restart => Cause::Restart(Empty {}),
                        AttemptCause::Resume => Cause::Resume(Empty {}),
                        AttemptCause::WakeUp { woken_by } => match woken_by {
                            WokenBy::Result { result_id } => Cause::WokenByResultId(result_id),
                            WokenBy::Signal { signal_name } => {
                                Cause::WokenBySignalName(signal_name)
                            }
                            WokenBy::Cancel => Cause::WokenByCancel(Empty {}),
                        },
                    }),
                }
            }
        }

        impl TryFrom<invocation_status_v2::ErAttemptCause> for restate_types::journal_events::AttemptCause {
            type Error = ConversionError;

            fn try_from(
                value: invocation_status_v2::ErAttemptCause,
            ) -> Result<Self, ConversionError> {
                use invocation_status_v2::er_attempt_cause::Cause;
                use restate_types::journal_events::WokenBy;

                Ok(
                    match value
                        .cause
                        .ok_or_else(|| ConversionError::invalid_data_static("er_attempt_cause"))?
                    {
                        Cause::First(_) => Self::First,
                        Cause::Retry(_) => Self::Retry,
                        Cause::Restart(_) => Self::Restart,
                        Cause::Resume(_) => Self::Resume,
                        Cause::WokenByResultId(result_id) => Self::WakeUp {
                            woken_by: WokenBy::Result { result_id },
                        },
                        Cause::WokenBySignalName(signal_name) => Self::WakeUp {
                            woken_by: WokenBy::Signal { signal_name },
                        },
                        Cause::WokenByCancel(_) => Self::WakeUp {
                            woken_by: WokenBy::Cancel,
                        },
                    },
                )
            }
        }

        impl InvocationStatusV2 {
            /// Writes the explicit recovery only fields. Its pinned deployment goes in
            /// deployment_id, which the regular pinned deployment never sets on this family.
            fn set_explicit_recovery(
                &mut self,
                explicit_recovery_status: crate::invocation_status_table::ExplicitRecoveryStatus,
            ) {
                let crate::invocation_status_table::ExplicitRecoveryStatus {
                    pinned_deployment_id,
                    attempt,
                    next_result_id,
                    cancelled,
                    forwarded_notifications,
                    attempt_status,
                    awaited_recorded_results,
                } = explicit_recovery_status;
                debug_assert!(
                    self.deployment_id.is_none() && self.service_protocol_version.is_none(),
                    "an explicit recovery invocation has no regular pinned deployment"
                );
                self.explicit_recovery = true;
                self.deployment_id = pinned_deployment_id.map(|id| id.to_string());
                self.er_attempt = attempt;
                self.er_next_result_id = next_result_id.get();
                self.er_cancelled = cancelled;
                self.er_forwarded_notifications = forwarded_notifications;
                let (running, cause) = match attempt_status {
                    crate::invocation_status_table::ExplicitRecoveryAttemptStatus::Running {
                        cause,
                    } => (true, Some(cause)),
                    crate::invocation_status_table::ExplicitRecoveryAttemptStatus::NotRunning {
                        next_cause,
                    } => (false, next_cause),
                };
                self.er_attempt_running = running;
                self.er_attempt_cause = cause.map(Into::into);
                self.er_awaited_recorded_results = awaited_recorded_results
                    .into_iter()
                    .map(|(result_id, level)| {
                        let level = match level {
                            restate_types::journal_events::RecordLevel::Summary => {
                                invocation_status_v2::ErRecordLevel::Summary
                            }
                            restate_types::journal_events::RecordLevel::Full => {
                                invocation_status_v2::ErRecordLevel::Full
                            }
                        };
                        (result_id.get(), level.into())
                    })
                    .collect();
            }

            fn from_status_without_explicit_recovery(
                value: crate::invocation_status_table::InvocationStatus,
            ) -> Self {
                match value {
                    crate::invocation_status_table::InvocationStatus::Scheduled(
                        crate::invocation_status_table::ScheduledInvocation {
                            metadata:
                                crate::invocation_status_table::PreFlightInvocationMetadata {
                                    response_sinks,
                                    vqueue_id,
                                    limit_key,
                                    timestamps,
                                    invocation_target,
                                    created_using_restate_version,
                                    source,
                                    execution_time,
                                    completion_retention_duration,
                                    journal_retention_duration,
                                    idempotency_key,
                                    random_seed,
                                    creation_seq,
                                    explicit_recovery: _,
                                    input:
                                        PreFlightInvocationArgument::Input(PreFlightInvocationInput {
                                            argument,
                                            headers,
                                            span_context,
                                        }),
                                },
                        },
                    ) => InvocationStatusV2 {
                        status: invocation_status_v2::Status::Scheduled.into(),
                        vqueue_id: vqueue_id.map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                        limit_key: limit_key.to_string(),
                        invocation_target: Some(invocation_target.into()),
                        source: Some(source.into()),
                        span_context: Some(span_context.into()),
                        creation_time: timestamps.creation_time().as_u64(),
                        created_using_restate_version: created_using_restate_version.into_string(),
                        modification_time: timestamps.modification_time().as_u64(),
                        inboxed_transition_time: timestamps
                            .inboxed_transition_time()
                            .map(|t| t.as_u64()),
                        scheduled_transition_time: timestamps
                            .scheduled_transition_time()
                            .map(|t| t.as_u64()),
                        running_transition_time: timestamps
                            .running_transition_time()
                            .map(|t| t.as_u64()),
                        completed_transition_time: timestamps
                            .completed_transition_time()
                            .map(|t| t.as_u64()),
                        response_sinks: response_sinks
                            .into_iter()
                            .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                            .collect(),
                        argument: Some(argument),
                        headers: headers.into_iter().map(Into::into).collect(),
                        execution_time: execution_time.map(|t| t.as_u64()),
                        completion_retention_duration: Some(completion_retention_duration.into()),
                        journal_retention_duration: Some(journal_retention_duration.into()),
                        idempotency_key: idempotency_key.map(|key| key.to_string()),
                        inbox_sequence_number: None,
                        journal_length: 0,
                        commands: 0,
                        deployment_id: None,
                        service_protocol_version: None,
                        hotfix_apply_cancellation_after_deployment_is_pinned: false,
                        waiting_for_completions: vec![],
                        waiting_for_signal_indexes: vec![],
                        waiting_for_signal_names: vec![],
                        nested_futures: vec![],
                        combinator_type: super::CombinatorType::Unknown.into(),
                        output: None,
                        random_seed,
                        creation_seq: creation_seq.map(Seq::as_u64),
                        ..Default::default()
                    },
                    crate::invocation_status_table::InvocationStatus::Scheduled(
                        crate::invocation_status_table::ScheduledInvocation {
                            metadata:
                                crate::invocation_status_table::PreFlightInvocationMetadata {
                                    vqueue_id,
                                    limit_key,
                                    response_sinks,
                                    timestamps,
                                    invocation_target,
                                    created_using_restate_version,
                                    source,
                                    execution_time,
                                    completion_retention_duration,
                                    journal_retention_duration,
                                    idempotency_key,
                                    input:
                                        PreFlightInvocationArgument::Journal(
                                            PreFlightInvocationJournal {
                                                journal_metadata,
                                                pinned_deployment,
                                            },
                                        ),
                                    random_seed,
                                    creation_seq,
                                    explicit_recovery: _,
                                },
                        },
                    ) => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };

                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Scheduled.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: response_sinks
                                .into_iter()
                                .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                                .collect(),
                            argument: None,
                            headers: Default::default(),
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: None,
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            hotfix_apply_cancellation_after_deployment_is_pinned: false,
                            waiting_for_completions: vec![],
                            waiting_for_signal_indexes: vec![],
                            waiting_for_signal_names: vec![],
                            nested_futures: vec![],
                            combinator_type: super::CombinatorType::Unknown.into(),
                            output: None,
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Inboxed(
                        crate::invocation_status_table::InboxedInvocation {
                            metadata:
                                crate::invocation_status_table::PreFlightInvocationMetadata {
                                    vqueue_id,
                                    limit_key,
                                    response_sinks,
                                    timestamps,
                                    invocation_target,
                                    created_using_restate_version,
                                    source,
                                    execution_time,
                                    completion_retention_duration,
                                    journal_retention_duration,
                                    idempotency_key,
                                    random_seed,
                                    creation_seq,
                                    explicit_recovery: _,
                                    input:
                                        PreFlightInvocationArgument::Input(PreFlightInvocationInput {
                                            argument,
                                            headers,
                                            span_context,
                                        }),
                                },
                            inbox_sequence_number,
                        },
                    ) => InvocationStatusV2 {
                        status: invocation_status_v2::Status::Inboxed.into(),
                        vqueue_id: vqueue_id.map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                        limit_key: limit_key.to_string(),
                        invocation_target: Some(invocation_target.into()),
                        source: Some(source.into()),
                        span_context: Some(span_context.into()),
                        creation_time: timestamps.creation_time().as_u64(),
                        created_using_restate_version: created_using_restate_version.into_string(),
                        modification_time: timestamps.modification_time().as_u64(),
                        inboxed_transition_time: timestamps
                            .inboxed_transition_time()
                            .map(|t| t.as_u64()),
                        scheduled_transition_time: timestamps
                            .scheduled_transition_time()
                            .map(|t| t.as_u64()),
                        running_transition_time: timestamps
                            .running_transition_time()
                            .map(|t| t.as_u64()),
                        completed_transition_time: timestamps
                            .completed_transition_time()
                            .map(|t| t.as_u64()),
                        response_sinks: response_sinks
                            .into_iter()
                            .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                            .collect(),
                        argument: Some(argument),
                        headers: headers.into_iter().map(Into::into).collect(),
                        execution_time: execution_time.map(|t| t.as_u64()),
                        completion_retention_duration: Some(completion_retention_duration.into()),
                        journal_retention_duration: Some(journal_retention_duration.into()),
                        idempotency_key: idempotency_key.map(|key| key.to_string()),
                        inbox_sequence_number: Some(inbox_sequence_number),
                        journal_length: 0,
                        commands: 0,
                        deployment_id: None,
                        service_protocol_version: None,
                        hotfix_apply_cancellation_after_deployment_is_pinned: false,
                        waiting_for_completions: vec![],
                        waiting_for_signal_indexes: vec![],
                        waiting_for_signal_names: vec![],
                        nested_futures: vec![],
                        combinator_type: super::CombinatorType::Unknown.into(),
                        output: None,
                        random_seed,
                        creation_seq: creation_seq.map(Seq::as_u64),
                        ..Default::default()
                    },
                    crate::invocation_status_table::InvocationStatus::Inboxed(
                        crate::invocation_status_table::InboxedInvocation {
                            metadata:
                                crate::invocation_status_table::PreFlightInvocationMetadata {
                                    vqueue_id,
                                    limit_key,
                                    response_sinks,
                                    timestamps,
                                    invocation_target,
                                    created_using_restate_version,
                                    source,
                                    execution_time,
                                    completion_retention_duration,
                                    journal_retention_duration,
                                    idempotency_key,
                                    input:
                                        PreFlightInvocationArgument::Journal(
                                            PreFlightInvocationJournal {
                                                journal_metadata,
                                                pinned_deployment,
                                            },
                                        ),
                                    random_seed,
                                    creation_seq,
                                    explicit_recovery: _,
                                },
                            inbox_sequence_number,
                        },
                    ) => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };
                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Inboxed.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: response_sinks
                                .into_iter()
                                .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                                .collect(),
                            argument: None,
                            headers: Default::default(),
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: Some(inbox_sequence_number),
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            hotfix_apply_cancellation_after_deployment_is_pinned: false,
                            waiting_for_completions: vec![],
                            waiting_for_signal_indexes: vec![],
                            waiting_for_signal_names: vec![],
                            nested_futures: vec![],
                            combinator_type: super::CombinatorType::Unknown.into(),
                            output: None,
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Invoked(
                        crate::invocation_status_table::InFlightInvocationMetadata {
                            vqueue_id,
                            limit_key,
                            invocation_target,
                            created_using_restate_version,
                            journal_metadata,
                            pinned_deployment,
                            response_sinks,
                            timestamps,
                            source,
                            execution_time,
                            completion_retention_duration,
                            journal_retention_duration,
                            idempotency_key,
                            hotfix_apply_cancellation_after_deployment_is_pinned,
                            random_seed,
                            creation_seq,
                            explicit_recovery: _,
                        },
                    ) => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };

                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Invoked.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: response_sinks
                                .into_iter()
                                .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                                .collect(),
                            argument: None,
                            headers: vec![],
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: None,
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            waiting_for_completions: vec![],
                            waiting_for_signal_indexes: vec![],
                            waiting_for_signal_names: vec![],
                            nested_futures: vec![],
                            combinator_type: super::CombinatorType::Unknown.into(),
                            output: None,
                            hotfix_apply_cancellation_after_deployment_is_pinned,
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Suspended {
                        metadata:
                            crate::invocation_status_table::InFlightInvocationMetadata {
                                vqueue_id,
                                limit_key,
                                invocation_target,
                                created_using_restate_version,
                                journal_metadata,
                                pinned_deployment,
                                response_sinks,
                                timestamps,
                                source,
                                execution_time,
                                completion_retention_duration,
                                journal_retention_duration,
                                idempotency_key,
                                hotfix_apply_cancellation_after_deployment_is_pinned,
                                random_seed,
                                creation_seq,
                                explicit_recovery: _,
                            },
                        awaiting_on,
                    } => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };

                        let (combinator_type, notification_ids, nested_futures) =
                            awaiting_on.split();

                        let mut waiting_for_completions: Vec<u32> = Default::default();
                        let mut waiting_for_signal_indexes: Vec<u32> = Default::default();
                        let mut waiting_for_signal_names: Vec<String> = Default::default();

                        for id in notification_ids {
                            match id {
                                journal_v2::NotificationId::CompletionId(c) => {
                                    waiting_for_completions.push(c);
                                }
                                journal_v2::NotificationId::SignalIndex(c) => {
                                    waiting_for_signal_indexes.push(c);
                                }
                                journal_v2::NotificationId::SignalName(s) => {
                                    waiting_for_signal_names.push(s.to_string());
                                }
                            };
                        }

                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Suspended.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: response_sinks
                                .into_iter()
                                .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                                .collect(),
                            argument: None,
                            headers: vec![],
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: None,
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            waiting_for_completions,
                            waiting_for_signal_indexes,
                            waiting_for_signal_names,
                            nested_futures: nested_futures.into_iter().map(Into::into).collect(),
                            combinator_type: super::CombinatorType::from(combinator_type).into(),
                            output: None,
                            hotfix_apply_cancellation_after_deployment_is_pinned,
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Paused(
                        crate::invocation_status_table::InFlightInvocationMetadata {
                            vqueue_id,
                            limit_key,
                            invocation_target,
                            created_using_restate_version,
                            journal_metadata,
                            pinned_deployment,
                            response_sinks,
                            timestamps,
                            source,
                            execution_time,
                            completion_retention_duration,
                            journal_retention_duration,
                            idempotency_key,
                            hotfix_apply_cancellation_after_deployment_is_pinned,
                            random_seed,
                            creation_seq,
                            explicit_recovery: _,
                        },
                    ) => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };

                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Paused.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: response_sinks
                                .into_iter()
                                .map(|s| ServiceInvocationResponseSink::from(Some(s)))
                                .collect(),
                            argument: None,
                            headers: vec![],
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: None,
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            waiting_for_completions: vec![],
                            waiting_for_signal_indexes: vec![],
                            waiting_for_signal_names: vec![],
                            nested_futures: vec![],
                            combinator_type: super::CombinatorType::Unknown.into(),
                            output: None,
                            hotfix_apply_cancellation_after_deployment_is_pinned,
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Completed(
                        crate::invocation_status_table::CompletedInvocation {
                            vqueue_id,
                            limit_key,
                            invocation_target,
                            created_using_restate_version,
                            source,
                            execution_time,
                            idempotency_key,
                            timestamps,
                            response_result,
                            completion_retention_duration,
                            journal_retention_duration,
                            journal_metadata,
                            pinned_deployment,
                            random_seed,
                            creation_seq,
                            explicit_recovery: _,
                        },
                    ) => {
                        let (deployment_id, service_protocol_version) = match pinned_deployment {
                            None => (None, None),
                            Some(pinned_deployment) => (
                                Some(pinned_deployment.deployment_id.to_string()),
                                Some(pinned_deployment.service_protocol_version.as_repr()),
                            ),
                        };

                        InvocationStatusV2 {
                            status: invocation_status_v2::Status::Completed.into(),
                            vqueue_id: vqueue_id
                                .map(|qid| Bytes::copy_from_slice(qid.as_raw_bytes())),
                            limit_key: limit_key.to_string(),
                            invocation_target: Some(invocation_target.into()),
                            source: Some(source.into()),
                            span_context: Some(journal_metadata.span_context.into()),
                            creation_time: timestamps.creation_time().as_u64(),
                            created_using_restate_version: created_using_restate_version
                                .into_string(),
                            modification_time: timestamps.modification_time().as_u64(),
                            inboxed_transition_time: timestamps
                                .inboxed_transition_time()
                                .map(|t| t.as_u64()),
                            scheduled_transition_time: timestamps
                                .scheduled_transition_time()
                                .map(|t| t.as_u64()),
                            running_transition_time: timestamps
                                .running_transition_time()
                                .map(|t| t.as_u64()),
                            completed_transition_time: timestamps
                                .completed_transition_time()
                                .map(|t| t.as_u64()),
                            response_sinks: vec![],
                            argument: None,
                            headers: vec![],
                            execution_time: execution_time.map(|t| t.as_u64()),
                            completion_retention_duration: Some(
                                completion_retention_duration.into(),
                            ),
                            journal_retention_duration: Some(journal_retention_duration.into()),
                            idempotency_key: idempotency_key.map(|key| key.to_string()),
                            inbox_sequence_number: None,
                            journal_length: journal_metadata.length,
                            commands: journal_metadata.commands,
                            deployment_id,
                            service_protocol_version,
                            hotfix_apply_cancellation_after_deployment_is_pinned: false,
                            waiting_for_completions: vec![],
                            waiting_for_signal_indexes: vec![],
                            waiting_for_signal_names: vec![],
                            nested_futures: vec![],
                            combinator_type: super::CombinatorType::Unknown.into(),
                            output: Some(response_result.into_output()),
                            random_seed,
                            creation_seq: creation_seq.map(Seq::as_u64),
                            ..Default::default()
                        }
                    }
                    crate::invocation_status_table::InvocationStatus::Free => {
                        panic!(
                            "Unexpected serialization of Free status. This is a bug of the invocation status table"
                        )
                    }
                }
            }
        }

        impl TryFrom<InvocationV2Lite> for crate::invocation_status_table::InvocationLite {
            type Error = ConversionError;

            fn try_from(value: InvocationV2Lite) -> Result<Self, ConversionError> {
                let InvocationV2Lite {
                    status,
                    invocation_target,
                    vqueue_id,
                    creation_seq,
                } = value;

                let invocation_target = expect_or_fail!(invocation_target)?.try_into()?;
                let status = match status.try_into().unwrap_or_default() {
                    invocation_status_v2::Status::Scheduled => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Scheduled
                    }
                    invocation_status_v2::Status::Inboxed => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Inboxed
                    }
                    invocation_status_v2::Status::Invoked => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Invoked
                    }
                    invocation_status_v2::Status::Suspended => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Suspended
                    }
                    invocation_status_v2::Status::Completed => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Completed
                    }
                    invocation_status_v2::Status::Paused => {
                        crate::invocation_status_table::InvocationStatusDiscriminants::Paused
                    }
                    invocation_status_v2::Status::UnknownStatus => {
                        return Err(ConversionError::unexpected_enum_variant(
                            "status",
                            value.status,
                        ));
                    }
                };

                let vqueue_id = vqueue_id.map(|buf| VQueueId::from_raw_bytes(&mut buf.as_ref()));
                Ok(crate::invocation_status_table::InvocationLite {
                    status,
                    invocation_target,
                    vqueue_id,
                    creation_seq: creation_seq.map(Seq::new),
                })
            }
        }

        impl From<crate::invocation_status_table::InvocationLite> for InvocationV2Lite {
            fn from(_: crate::invocation_status_table::InvocationLite) -> Self {
                panic!(
                    "Unexpected usage of InvocationLite, this data structure can be used only for reading, and never for writing"
                )
            }
        }

        fn derive_pinned_deployment(
            deployment_id: Option<String>,
            service_protocol_version: Option<i32>,
        ) -> Result<Option<PinnedDeployment>, ConversionError> {
            let deployment_id = deployment_id
                .map(|deployment_id| deployment_id.parse().expect("valid deployment id"));

            if let Some(deployment_id) = deployment_id {
                let service_protocol_version = service_protocol_version.ok_or_else(|| {
                    ConversionError::invalid_data_static(
                        "service_protocol_version has not been set",
                    )
                })?;
                let service_protocol_version =
                    ServiceProtocolVersion::try_from(service_protocol_version).map_err(|_| {
                        ConversionError::unexpected_enum_variant(
                            "service_protocol_version",
                            service_protocol_version,
                        )
                    })?;
                Ok(Some(PinnedDeployment::new(
                    deployment_id,
                    service_protocol_version,
                )))
            } else {
                Ok(None)
            }
        }

        impl TryFrom<JournalMeta> for crate::invocation_status_table::JournalMetadata {
            type Error = ConversionError;

            fn try_from(value: JournalMeta) -> Result<Self, ConversionError> {
                let length = value.length;
                let span_context =
                    restate_types::invocation::ServiceInvocationSpanContext::try_from(
                        value
                            .span_context
                            .ok_or_else(|| ConversionError::missing_field("span_context"))?,
                    )?;
                Ok(crate::invocation_status_table::JournalMetadata {
                    length,
                    commands: 0,
                    span_context,
                })
            }
        }

        impl From<crate::invocation_status_table::JournalMetadata> for JournalMeta {
            fn from(value: crate::invocation_status_table::JournalMetadata) -> Self {
                let crate::invocation_status_table::JournalMetadata {
                    span_context,
                    length,
                    ..
                } = value;

                JournalMeta {
                    length,
                    span_context: Some(SpanContext::from(span_context)),
                }
            }
        }

        impl TryFrom<Source> for restate_types::invocation::Source {
            type Error = ConversionError;

            fn try_from(value: Source) -> Result<Self, ConversionError> {
                let source = match value
                    .source
                    .ok_or_else(|| ConversionError::missing_field("source"))?
                {
                    source::Source::Ingress(ingress) => restate_types::invocation::Source::Ingress(
                        PartitionProcessorRpcRequestId::from_slice(&ingress.rpc_id)
                            // TODO this should become an hard error in Restate 1.3
                            .unwrap_or_default(),
                    ),
                    source::Source::Subscription(subscription) => {
                        restate_types::invocation::Source::Subscription(
                            restate_types::identifiers::SubscriptionId::from_slice(
                                &subscription.subscription_id,
                            )
                            .map_err(ConversionError::invalid_data)?,
                        )
                    }
                    source::Source::Service(service) => restate_types::invocation::Source::Service(
                        restate_types::identifiers::InvocationId::try_from(
                            service
                                .invocation_id
                                .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                        )?,
                        restate_types::invocation::InvocationTarget::try_from(
                            service.invocation_target.ok_or_else(|| {
                                ConversionError::missing_field("invocation_target")
                            })?,
                        )?,
                    ),
                    source::Source::RestartAsNew(service) => {
                        restate_types::invocation::Source::RestartAsNew(
                            restate_types::identifiers::InvocationId::try_from(
                                service.invocation_id.ok_or_else(|| {
                                    ConversionError::missing_field("invocation_id")
                                })?,
                            )?,
                        )
                    }
                    source::Source::Internal(_) => restate_types::invocation::Source::Internal,
                    source::Source::Ingestion(_) => restate_types::invocation::Source::Ingestion,
                };

                Ok(source)
            }
        }

        impl From<restate_types::invocation::Source> for Source {
            fn from(value: restate_types::invocation::Source) -> Self {
                let source = match value {
                    restate_types::invocation::Source::Ingress(rpc_id) => {
                        source::Source::Ingress(source::Ingress {
                            rpc_id: rpc_id.to_bytes().to_vec().into(),
                        })
                    }
                    restate_types::invocation::Source::Subscription(sub_id) => {
                        source::Source::Subscription(source::Subscription {
                            subscription_id: sub_id.to_bytes().to_vec().into(),
                        })
                    }
                    restate_types::invocation::Source::Service(
                        invocation_id,
                        invocation_target,
                    ) => source::Source::Service(source::Service {
                        invocation_id: Some(InvocationId::from(invocation_id)),
                        invocation_target: Some(InvocationTarget::from(invocation_target)),
                    }),
                    restate_types::invocation::Source::RestartAsNew(invocation_id) => {
                        source::Source::RestartAsNew(source::RestartAsNew {
                            invocation_id: Some(InvocationId::from(invocation_id)),
                        })
                    }
                    restate_types::invocation::Source::Internal => source::Source::Internal(()),
                    restate_types::invocation::Source::Ingestion => {
                        source::Source::Ingestion(IngestionSource::default())
                    }
                };

                Source {
                    source: Some(source),
                }
            }
        }

        impl From<&restate_types::invocation::Source> for Source {
            fn from(value: &restate_types::invocation::Source) -> Self {
                let source = match value {
                    restate_types::invocation::Source::Ingress(rpc_id) => {
                        source::Source::Ingress(source::Ingress {
                            rpc_id: rpc_id.to_bytes().to_vec().into(),
                        })
                    }
                    restate_types::invocation::Source::Subscription(sub_id) => {
                        source::Source::Subscription(source::Subscription {
                            subscription_id: sub_id.to_bytes().to_vec().into(),
                        })
                    }
                    restate_types::invocation::Source::Service(
                        invocation_id,
                        invocation_target,
                    ) => source::Source::Service(source::Service {
                        invocation_id: Some(InvocationId::from(*invocation_id)),
                        invocation_target: Some(InvocationTarget::from(invocation_target)),
                    }),
                    restate_types::invocation::Source::RestartAsNew(invocation_id) => {
                        source::Source::RestartAsNew(source::RestartAsNew {
                            invocation_id: Some(InvocationId::from(*invocation_id)),
                        })
                    }
                    restate_types::invocation::Source::Internal => source::Source::Internal(()),
                    restate_types::invocation::Source::Ingestion => {
                        source::Source::Ingestion(IngestionSource::default())
                    }
                };

                Source {
                    source: Some(source),
                }
            }
        }

        impl TryFrom<InboxEntry> for crate::inbox_table::InboxEntry {
            type Error = ConversionError;

            fn try_from(value: InboxEntry) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .entry
                        .ok_or_else(|| ConversionError::missing_field("entry"))?
                    {
                        inbox_entry::Entry::Invocation(invocation) => {
                            crate::inbox_table::InboxEntry::Invocation(
                                restate_types::identifiers::ServiceId::try_from(
                                    invocation.service_id.ok_or_else(|| {
                                        ConversionError::missing_field("service_id")
                                    })?,
                                )?,
                                restate_types::identifiers::InvocationId::try_from(
                                    invocation.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                            )
                        }
                        inbox_entry::Entry::StateMutation(state_mutation) => {
                            crate::inbox_table::InboxEntry::StateMutation(
                                restate_types::state_mut::ExternalStateMutation::try_from(
                                    state_mutation,
                                )?,
                            )
                        }
                    },
                )
            }
        }

        impl From<crate::inbox_table::InboxEntry> for InboxEntry {
            fn from(inbox_entry: crate::inbox_table::InboxEntry) -> Self {
                let inbox_entry = match inbox_entry {
                    crate::inbox_table::InboxEntry::Invocation(service_id, invocation_id) => {
                        inbox_entry::Entry::Invocation(inbox_entry::Invocation {
                            service_id: Some(service_id.into()),
                            invocation_id: Some(InvocationId::from(invocation_id)),
                        })
                    }
                    crate::inbox_table::InboxEntry::StateMutation(state_mutation) => {
                        inbox_entry::Entry::StateMutation(StateMutation::from(state_mutation))
                    }
                };

                InboxEntry {
                    entry: Some(inbox_entry),
                }
            }
        }

        impl TryFrom<ServiceInvocation> for restate_types::invocation::ServiceInvocation {
            type Error = ConversionError;

            fn try_from(value: ServiceInvocation) -> Result<Self, ConversionError> {
                let ServiceInvocation {
                    invocation_id,
                    invocation_target,
                    response_sink,
                    span_context,
                    argument,
                    source,
                    headers,
                    execution_time,
                    idempotency_key,
                    completion_retention_duration,
                    journal_retention_duration,
                    submit_notification_sink,
                    restate_version,
                    limit_key,
                    protocol_family,
                } = value;

                let invocation_id = restate_types::identifiers::InvocationId::try_from(
                    invocation_id.ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                )?;

                let invocation_target = restate_types::invocation::InvocationTarget::try_from(
                    invocation_target
                        .ok_or_else(|| ConversionError::missing_field("invocation_target"))?,
                )?;

                let span_context = span_context_or_empty(span_context)?;

                let response_sink = Option::<
                    restate_types::invocation::ServiceInvocationResponseSink,
                >::try_from(
                    response_sink.ok_or_else(|| ConversionError::missing_field("response_sink"))?,
                )?;

                let source = restate_types::invocation::Source::try_from(
                    source.ok_or_else(|| ConversionError::missing_field("source"))?,
                )?;

                let headers = headers
                    .into_iter()
                    .map(restate_types::invocation::Header::try_from)
                    .collect::<Result<Vec<_>, ConversionError>>()?;

                let execution_time = if execution_time == 0 {
                    None
                } else {
                    Some(MillisSinceEpoch::new(execution_time))
                };

                let completion_retention_duration = completion_retention_duration
                    .map(std::time::Duration::try_from)
                    .transpose()?
                    .unwrap_or_default();
                let journal_retention_duration = journal_retention_duration
                    .map(std::time::Duration::try_from)
                    .transpose()?
                    .unwrap_or_default();

                let idempotency_key = idempotency_key.map(ByteString::from);

                let submit_notification_sink = submit_notification_sink
                    .map(TryInto::try_into)
                    .transpose()?;

                // Scope is persisted as part of InvocationTarget since v1.7.0
                let limit_key = limit_key.parse().map_err(ConversionError::invalid_data)?;

                Ok(restate_types::invocation::ServiceInvocation {
                    invocation_id,
                    invocation_target,
                    argument,
                    source,
                    response_sink,
                    span_context,
                    headers,
                    execution_time,
                    completion_retention_duration,
                    journal_retention_duration,
                    idempotency_key,
                    limit_key,
                    submit_notification_sink,
                    restate_version: restate_version_from_pb(restate_version),
                    protocol_family: protocol_family_from_pb(protocol_family)?,
                })
            }
        }

        impl From<restate_types::invocation::ServiceInvocation> for ServiceInvocation {
            fn from(value: restate_types::invocation::ServiceInvocation) -> Self {
                let limit_key = value.limit_key.to_string();
                // Scope is persisted as part of InvocationTarget since v1.7.0
                let invocation_target = InvocationTarget::from(value.invocation_target);
                let span_context = SpanContext::from(value.span_context);
                let response_sink = ServiceInvocationResponseSink::from(value.response_sink);
                let source = Source::from(value.source);
                let headers = value.headers.into_iter().map(Into::into).collect();

                ServiceInvocation {
                    invocation_id: Some(InvocationId::from(value.invocation_id)),
                    invocation_target: Some(invocation_target),
                    span_context: Some(span_context),
                    response_sink: Some(response_sink),
                    argument: value.argument,
                    source: Some(source),
                    headers,
                    execution_time: value.execution_time.map(|m| m.as_u64()).unwrap_or_default(),
                    completion_retention_duration: Some(value.completion_retention_duration.into()),
                    journal_retention_duration: Some(value.journal_retention_duration.into()),
                    idempotency_key: value.idempotency_key.map(|s| s.to_string()),
                    submit_notification_sink: value.submit_notification_sink.map(Into::into),
                    restate_version: value.restate_version.into_string(),
                    limit_key,
                    protocol_family: protocol_family_to_pb(value.protocol_family),
                }
            }
        }

        impl From<Box<restate_types::invocation::ServiceInvocation>> for ServiceInvocation {
            fn from(value: Box<restate_types::invocation::ServiceInvocation>) -> Self {
                Self::from(*value)
            }
        }

        impl From<&restate_types::invocation::ServiceInvocation> for ServiceInvocation {
            fn from(value: &restate_types::invocation::ServiceInvocation) -> Self {
                let invocation_target = InvocationTarget::from(&value.invocation_target);
                let span_context = value.span_context.clone().into();
                let response_sink =
                    ServiceInvocationResponseSink::from(value.response_sink.as_ref());
                let source = Source::from(&value.source);
                let headers = value.headers.iter().map(|h| h.clone().into()).collect();

                ServiceInvocation {
                    invocation_id: Some(InvocationId::from(value.invocation_id)),
                    invocation_target: Some(invocation_target),
                    span_context: Some(span_context),
                    response_sink: Some(response_sink),
                    argument: value.argument.clone(),
                    source: Some(source),
                    headers,
                    execution_time: value.execution_time.map(|m| m.as_u64()).unwrap_or_default(),
                    completion_retention_duration: Some(value.completion_retention_duration.into()),
                    journal_retention_duration: Some(value.journal_retention_duration.into()),
                    idempotency_key: value.idempotency_key.as_ref().map(|s| s.to_string()),
                    submit_notification_sink: value.submit_notification_sink.map(Into::into),
                    restate_version: value.restate_version.clone().into_string(),
                    limit_key: value.limit_key.to_string(),
                    protocol_family: protocol_family_to_pb(value.protocol_family),
                }
            }
        }

        impl TryFrom<SubmitNotificationSink> for restate_types::invocation::SubmitNotificationSink {
            type Error = ConversionError;

            fn try_from(value: SubmitNotificationSink) -> Result<Self, ConversionError> {
                let notification_sink = match value
                    .notification_sink
                    .ok_or_else(|| ConversionError::missing_field("notification_sink"))?
                {
                    submit_notification_sink::NotificationSink::Ingress(
                        submit_notification_sink::Ingress { request_id },
                    ) => restate_types::invocation::SubmitNotificationSink::Ingress {
                        request_id:
                            restate_types::identifiers::PartitionProcessorRpcRequestId::from_slice(
                                request_id.as_ref(),
                            )
                            .map_err(ConversionError::invalid_data)?,
                    },
                };

                Ok(notification_sink)
            }
        }

        impl From<restate_types::invocation::SubmitNotificationSink> for SubmitNotificationSink {
            fn from(value: restate_types::invocation::SubmitNotificationSink) -> Self {
                let notification_sink = match value {
                    restate_types::invocation::SubmitNotificationSink::Ingress { request_id } => {
                        submit_notification_sink::NotificationSink::Ingress(
                            submit_notification_sink::Ingress {
                                request_id: Bytes::copy_from_slice(&request_id.to_bytes()),
                            },
                        )
                    }
                };

                SubmitNotificationSink {
                    notification_sink: Some(notification_sink),
                }
            }
        }

        impl TryFrom<StateMutation> for restate_types::state_mut::ExternalStateMutation {
            type Error = ConversionError;

            fn try_from(state_mutation: StateMutation) -> Result<Self, ConversionError> {
                let service_id = restate_types::identifiers::ServiceId::try_from(
                    state_mutation
                        .service_id
                        .ok_or_else(|| ConversionError::missing_field("service_id"))?,
                )?;
                let state = state_mutation
                    .kv_pairs
                    .into_iter()
                    .map(|kv| (kv.key, kv.value))
                    .collect();

                // This message only encodes state mutations in the legacy (pre-vqueues) inbox,
                // which doesn't store an id. That's fine because the legacy inbox identifies
                // entries by their inbox sequence number and never uses the id. State mutations
                // from the legacy inbox are dropped during the vqueues migration, so they never
                // become vqueue entries that would need an id.
                Ok(restate_types::state_mut::ExternalStateMutation::new(
                    service_id,
                    state_mutation.version,
                    state,
                ))
            }
        }

        impl From<restate_types::state_mut::ExternalStateMutation> for StateMutation {
            fn from(state_mutation: restate_types::state_mut::ExternalStateMutation) -> Self {
                let service_id = ServiceId::from(state_mutation.service_id);
                let kv_pairs = state_mutation
                    .state
                    .into_iter()
                    .map(|(key, value)| KvPair { key, value })
                    .collect();

                StateMutation {
                    service_id: Some(service_id),
                    version: state_mutation.version,
                    kv_pairs,
                }
            }
        }

        impl TryFrom<InvocationTarget> for restate_types::invocation::InvocationTarget {
            type Error = ConversionError;

            fn try_from(value: InvocationTarget) -> Result<Self, ConversionError> {
                let name =
                    ByteString::try_from(value.name).map_err(ConversionError::invalid_data)?;
                let handler =
                    ByteString::try_from(value.handler).map_err(ConversionError::invalid_data)?;
                let scope = if let Some(ref scope) = value.scope {
                    Some(Scope::try_new(scope).map_err(ConversionError::invalid_data)?)
                } else {
                    None
                };

                match invocation_target::Ty::try_from(value.service_and_handler_ty) {
                    Ok(invocation_target::Ty::Service) => {
                        Ok(restate_types::invocation::InvocationTarget::Service {
                            name,
                            handler,
                            scope,
                        })
                    }
                    Ok(invocation_target::Ty::VirtualObjectExclusive) => {
                        Ok(restate_types::invocation::InvocationTarget::VirtualObject {
                            name,
                            handler,
                            key: ByteString::try_from(value.key)
                                .map_err(ConversionError::invalid_data)?,
                            handler_ty:
                                restate_types::invocation::VirtualObjectHandlerType::Exclusive,
                            scope,
                        })
                    }
                    Ok(invocation_target::Ty::VirtualObjectShared) => {
                        Ok(restate_types::invocation::InvocationTarget::VirtualObject {
                            name,
                            handler,
                            key: ByteString::try_from(value.key)
                                .map_err(ConversionError::invalid_data)?,
                            handler_ty: restate_types::invocation::VirtualObjectHandlerType::Shared,
                            scope,
                        })
                    }
                    Ok(invocation_target::Ty::WorkflowWorkflow) => {
                        Ok(restate_types::invocation::InvocationTarget::Workflow {
                            name,
                            handler,
                            key: ByteString::try_from(value.key)
                                .map_err(ConversionError::invalid_data)?,
                            handler_ty: restate_types::invocation::WorkflowHandlerType::Workflow,
                            scope,
                        })
                    }
                    Ok(invocation_target::Ty::WorkflowShared) => {
                        Ok(restate_types::invocation::InvocationTarget::Workflow {
                            name,
                            handler,
                            key: ByteString::try_from(value.key)
                                .map_err(ConversionError::invalid_data)?,
                            handler_ty: restate_types::invocation::WorkflowHandlerType::Shared,
                            scope,
                        })
                    }
                    _ => Err(ConversionError::unexpected_enum_variant(
                        "ty",
                        value.service_and_handler_ty,
                    )),
                }
            }
        }

        impl From<restate_types::invocation::InvocationTarget> for InvocationTarget {
            fn from(value: restate_types::invocation::InvocationTarget) -> Self {
                let scope = value.scope().map(|s| s.to_string());
                match value {
                    restate_types::invocation::InvocationTarget::Service {
                        name, handler, ..
                    } => InvocationTarget {
                        name: name.into_bytes(),
                        handler: handler.into_bytes(),
                        service_and_handler_ty: invocation_target::Ty::Service.into(),
                        scope,
                        ..InvocationTarget::default()
                    },
                    restate_types::invocation::InvocationTarget::VirtualObject {
                        name,
                        key,
                        handler,
                        handler_ty,
                        ..
                    } => InvocationTarget {
                        name: name.into_bytes(),
                        handler: handler.into_bytes(),
                        key: key.into_bytes(),
                        scope,
                        service_and_handler_ty: match handler_ty {
                            restate_types::invocation::VirtualObjectHandlerType::Shared => {
                                invocation_target::Ty::VirtualObjectShared
                            }
                            restate_types::invocation::VirtualObjectHandlerType::Exclusive => {
                                invocation_target::Ty::VirtualObjectExclusive
                            }
                        }
                        .into(),
                    },
                    restate_types::invocation::InvocationTarget::Workflow {
                        name,
                        key,
                        handler,
                        handler_ty,
                        ..
                    } => InvocationTarget {
                        name: name.into_bytes(),
                        handler: handler.into_bytes(),
                        key: key.into_bytes(),
                        scope,
                        service_and_handler_ty: match handler_ty {
                            restate_types::invocation::WorkflowHandlerType::Shared => {
                                invocation_target::Ty::WorkflowShared
                            }
                            restate_types::invocation::WorkflowHandlerType::Workflow => {
                                invocation_target::Ty::WorkflowWorkflow
                            }
                        }
                        .into(),
                    },
                }
            }
        }

        impl From<&restate_types::invocation::InvocationTarget> for InvocationTarget {
            fn from(value: &restate_types::invocation::InvocationTarget) -> Self {
                let scope = value.scope().map(|s| s.to_string());
                match value {
                    restate_types::invocation::InvocationTarget::Service {
                        name, handler, ..
                    } => InvocationTarget {
                        name: name.as_bytes().clone(),
                        handler: handler.as_bytes().clone(),
                        service_and_handler_ty: invocation_target::Ty::Service.into(),
                        scope,
                        ..InvocationTarget::default()
                    },
                    restate_types::invocation::InvocationTarget::VirtualObject {
                        name,
                        key,
                        handler,
                        handler_ty,
                        ..
                    } => InvocationTarget {
                        name: name.as_bytes().clone(),
                        handler: handler.as_bytes().clone(),
                        key: key.as_bytes().clone(),
                        scope,
                        service_and_handler_ty: match handler_ty {
                            restate_types::invocation::VirtualObjectHandlerType::Shared => {
                                invocation_target::Ty::VirtualObjectShared
                            }
                            restate_types::invocation::VirtualObjectHandlerType::Exclusive => {
                                invocation_target::Ty::VirtualObjectExclusive
                            }
                        }
                        .into(),
                    },
                    restate_types::invocation::InvocationTarget::Workflow {
                        name,
                        key,
                        handler,
                        handler_ty,
                        ..
                    } => InvocationTarget {
                        name: name.as_bytes().clone(),
                        handler: handler.as_bytes().clone(),
                        key: key.as_bytes().clone(),
                        scope,
                        service_and_handler_ty: match handler_ty {
                            restate_types::invocation::WorkflowHandlerType::Shared => {
                                invocation_target::Ty::WorkflowShared
                            }
                            restate_types::invocation::WorkflowHandlerType::Workflow => {
                                invocation_target::Ty::WorkflowWorkflow
                            }
                        }
                        .into(),
                    },
                }
            }
        }

        impl TryFrom<ServiceId> for restate_types::identifiers::ServiceId {
            type Error = ConversionError;

            fn try_from(service_id: ServiceId) -> Result<Self, ConversionError> {
                // Safety: In principle, data is meant to be validated _before_ they
                // are written to storage.
                // RestrictedValue. Therefore, we validate it here.
                let scope = service_id
                    .scope
                    .as_ref()
                    .map(|scope| unsafe { Scope::new_unchecked(scope) });
                Ok(restate_types::identifiers::ServiceId::new(
                    scope,
                    ByteString::try_from(service_id.service_name)
                        .map_err(ConversionError::invalid_data)?,
                    ByteString::try_from(service_id.service_key)
                        .map_err(ConversionError::invalid_data)?,
                ))
            }
        }

        impl From<restate_types::identifiers::ServiceId> for ServiceId {
            fn from(service_id: restate_types::identifiers::ServiceId) -> Self {
                ServiceId {
                    service_key: service_id.key.into_bytes(),
                    service_name: service_id.service_name.into_bytes(),
                    scope: service_id.scope.map(|s| s.to_string()),
                }
            }
        }

        fn try_bytes_into_invocation_uuid(
            bytes: impl AsRef<[u8]>,
        ) -> Result<restate_types::identifiers::InvocationUuid, ConversionError> {
            restate_types::identifiers::InvocationUuid::from_slice(bytes.as_ref())
                .map_err(ConversionError::invalid_data)
        }

        impl TryFrom<SpanContext> for restate_types::invocation::ServiceInvocationSpanContext {
            type Error = ConversionError;

            fn try_from(value: SpanContext) -> Result<Self, ConversionError> {
                let SpanContext {
                    trace_id,
                    span_id,
                    trace_flags,
                    is_remote,
                    trace_state,
                    span_relation,
                } = value;

                let trace_id = try_bytes_into_trace_id(trace_id)?;
                let span_id = opentelemetry::trace::SpanId::from_bytes(span_id.to_be_bytes());
                let trace_flags = opentelemetry::trace::TraceFlags::new(
                    u8::try_from(trace_flags).map_err(ConversionError::invalid_data)?,
                );

                let span_relation = span_relation
                    .map(|span_relation| span_relation.try_into())
                    .transpose()
                    .map_err(ConversionError::invalid_data)?;

                Ok(
                    restate_types::invocation::ServiceInvocationSpanContext::new(
                        restate_types::invocation::SpanContextDef::new(
                            trace_id,
                            span_id,
                            trace_flags,
                            is_remote,
                            restate_types::invocation::TraceStateDef::new_header(trace_state),
                        ),
                        span_relation,
                    ),
                )
            }
        }

        // TODO(v1.9): Stop storing empty span contexts, and the 16 zero bytes of an untraced
        // span context's trace id, behind a partition feature that is on by default from v1.9.0,
        // like byte offsets. Leave them out only on partitions whose version barrier is at least
        // v1.8.2: v1.8.2 reads both as no trace (`span_context_or_empty`,
        // `try_bytes_into_trace_id`), but earlier releases reject them, and until every worker
        // runs v1.9.0 a cluster can still roll back to any v1.8.x. That saves 20 bytes per
        // untraced span context in the partition store. Bifrost records encode span contexts
        // with serde instead, which this doesn't change.
        impl From<restate_types::invocation::ServiceInvocationSpanContext> for SpanContext {
            fn from(value: restate_types::invocation::ServiceInvocationSpanContext) -> Self {
                let (span_context, span_cause) = value.into_span_context_and_cause();
                let span_id = u64::from_be_bytes(span_context.span_id().to_bytes());
                let trace_flags = u32::from(span_context.trace_flags().to_u8());
                let trace_id = Bytes::copy_from_slice(&span_context.trace_id().to_bytes());
                let is_remote = span_context.is_remote();
                let trace_state = span_context.into_trace_state().into_header();
                let span_relation = span_cause.map(SpanRelation::from);

                SpanContext {
                    trace_state,
                    span_id,
                    trace_flags,
                    trace_id,
                    is_remote,
                    span_relation,
                }
            }
        }

        impl From<&restate_types::invocation::ServiceInvocationSpanContext> for SpanContext {
            fn from(value: &restate_types::invocation::ServiceInvocationSpanContext) -> Self {
                let span_context = value.span_context();
                let trace_state = span_context.trace_state().header().into_owned();
                let span_id = u64::from_be_bytes(span_context.span_id().to_bytes());
                let trace_flags = u32::from(span_context.trace_flags().to_u8());
                let trace_id = Bytes::copy_from_slice(&span_context.trace_id().to_bytes());
                let is_remote = span_context.is_remote();
                let span_relation = value
                    .span_cause()
                    .map(|span_relation| SpanRelation::from(span_relation.clone()));

                SpanContext {
                    trace_state,
                    span_id,
                    trace_flags,
                    trace_id,
                    is_remote,
                    span_relation,
                }
            }
        }

        impl TryFrom<SpanRelation> for restate_types::invocation::SpanRelationCause {
            type Error = ConversionError;

            fn try_from(value: SpanRelation) -> Result<Self, ConversionError> {
                match value
                    .kind
                    .ok_or_else(|| ConversionError::missing_field("kind"))?
                {
                    span_relation::Kind::Parent(span_relation::Parent { span_id }) => {
                        let span_id =
                            opentelemetry::trace::SpanId::from_bytes(span_id.to_be_bytes());
                        Ok(Self::Parent(span_id))
                    }
                    span_relation::Kind::Linked(span_relation::Linked { trace_id, span_id }) => {
                        let trace_id = try_bytes_into_trace_id(trace_id)?;
                        let span_id =
                            opentelemetry::trace::SpanId::from_bytes(span_id.to_be_bytes());
                        Ok(Self::Linked(trace_id, span_id))
                    }
                }
            }
        }

        impl From<restate_types::invocation::SpanRelationCause> for SpanRelation {
            fn from(value: restate_types::invocation::SpanRelationCause) -> Self {
                let kind = match value {
                    restate_types::invocation::SpanRelationCause::Parent(span_id) => {
                        let span_id = u64::from_be_bytes(span_id.to_bytes());
                        span_relation::Kind::Parent(span_relation::Parent { span_id })
                    }
                    restate_types::invocation::SpanRelationCause::Linked(trace_id, span_id) => {
                        let span_id = u64::from_be_bytes(span_id.to_bytes());
                        let trace_id = Bytes::copy_from_slice(&trace_id.to_bytes());
                        span_relation::Kind::Linked(span_relation::Linked { trace_id, span_id })
                    }
                };

                Self { kind: Some(kind) }
            }
        }

        /// Reads a stored span context, reading a missing one as no trace.
        ///
        /// Writers still store every span context, even an empty one. Since v1.8.2 readers accept
        /// it missing, so writers can leave it out on partitions whose version barrier is at least
        /// v1.8.2, where no replica can roll back to a release that requires it. See the TODO on
        /// `From<ServiceInvocationSpanContext> for SpanContext`.
        fn span_context_or_empty(
            span_context: Option<SpanContext>,
        ) -> Result<restate_types::invocation::ServiceInvocationSpanContext, ConversionError>
        {
            span_context.map_or_else(
                || Ok(restate_types::invocation::ServiceInvocationSpanContext::empty()),
                TryInto::try_into,
            )
        }

        /// Reads a stored trace id: its 16 bytes, or no bytes for no trace.
        ///
        /// Writers still store [`TraceId::INVALID`] as 16 zero bytes. Since v1.8.2 readers accept
        /// no bytes, so writers can leave them out on partitions whose version barrier is at least
        /// v1.8.2, where no replica can roll back to a release that requires 16 bytes. See the
        /// TODO on `From<ServiceInvocationSpanContext> for SpanContext`.
        ///
        /// [`TraceId::INVALID`]: opentelemetry::trace::TraceId::INVALID
        pub(super) fn try_bytes_into_trace_id(
            mut bytes: impl Buf,
        ) -> Result<opentelemetry::trace::TraceId, ConversionError> {
            match bytes.remaining() {
                0 => Ok(opentelemetry::trace::TraceId::INVALID),
                16 => {
                    let mut bytes_array = [0; 16];
                    bytes.copy_to_slice(&mut bytes_array);
                    Ok(opentelemetry::trace::TraceId::from_bytes(bytes_array))
                }
                len => Err(ConversionError::InvalidData(anyhow!(
                    "trace id must be 16 bytes, or none for no trace, but has {len}"
                ))),
            }
        }

        impl TryFrom<ServiceInvocationResponseSink>
            for Option<restate_types::invocation::ServiceInvocationResponseSink>
        {
            type Error = ConversionError;

            fn try_from(value: ServiceInvocationResponseSink) -> Result<Self, ConversionError> {
                let response_sink = match value
                    .response_sink
                    .ok_or_else(|| ConversionError::missing_field("response_sink"))?
                {
                    ResponseSink::PartitionProcessor(partition_processor) => {
                        Some(
                            restate_types::invocation::ServiceInvocationResponseSink::PartitionProcessor(
                                restate_types::invocation::JournalCompletionTarget {
                                    caller_id:  restate_types::identifiers::InvocationId::from_slice(&partition_processor.caller)?,
                                    caller_completion_id: partition_processor.entry_index,
                                }
                            ),
                        )
                    }
                    ResponseSink::Ingress(ingress) => {
                        Some(
                            restate_types::invocation::ServiceInvocationResponseSink::Ingress {
                                request_id: restate_types::identifiers::PartitionProcessorRpcRequestId::from_slice(ingress.request_id.as_ref())
                                    .map_err(ConversionError::invalid_data)?

                            },
                        )
                    }
                    ResponseSink::None(_) => None,
                };

                Ok(response_sink)
            }
        }

        impl From<Option<restate_types::invocation::ServiceInvocationResponseSink>>
            for ServiceInvocationResponseSink
        {
            fn from(
                value: Option<restate_types::invocation::ServiceInvocationResponseSink>,
            ) -> Self {
                let response_sink = match value {
                    Some(
                        restate_types::invocation::ServiceInvocationResponseSink::PartitionProcessor(restate_types::invocation::JournalCompletionTarget {
                                                                                                         caller_id, caller_completion_id
                                                                                                     }),
                    ) => ResponseSink::PartitionProcessor(PartitionProcessor {
                        entry_index: caller_completion_id,
                        caller: caller_id.into(),
                    }),
                    Some(restate_types::invocation::ServiceInvocationResponseSink::Ingress {  request_id }) => {
                        ResponseSink::Ingress(Ingress {
                            request_id: Bytes::copy_from_slice(&request_id.to_bytes())
                        })
                    },
                    None => ResponseSink::None(Default::default()),
                };

                ServiceInvocationResponseSink {
                    response_sink: Some(response_sink),
                }
            }
        }

        impl From<Option<&restate_types::invocation::ServiceInvocationResponseSink>>
            for ServiceInvocationResponseSink
        {
            fn from(
                value: Option<&restate_types::invocation::ServiceInvocationResponseSink>,
            ) -> Self {
                let response_sink = match value {
                    Some(
                        restate_types::invocation::ServiceInvocationResponseSink::PartitionProcessor(restate_types::invocation::JournalCompletionTarget {
                                                                                                         caller_id, caller_completion_id
                                                                                                     }),
                    ) => ResponseSink::PartitionProcessor(PartitionProcessor {
                        entry_index: *caller_completion_id,
                        caller: (*caller_id).into(),
                    }),
                    Some(restate_types::invocation::ServiceInvocationResponseSink::Ingress {  request_id }) => {
                        ResponseSink::Ingress(Ingress {
                            request_id: Bytes::copy_from_slice(&request_id.to_bytes())
                        })
                    },
                    None => ResponseSink::None(Default::default()),
                };

                ServiceInvocationResponseSink {
                    response_sink: Some(response_sink),
                }
            }
        }

        impl TryFrom<Header> for restate_types::invocation::Header {
            type Error = ConversionError;

            fn try_from(value: Header) -> Result<Self, ConversionError> {
                let Header { name, value } = value;

                Ok(restate_types::invocation::Header::new(name, value))
            }
        }

        impl From<restate_types::invocation::Header> for Header {
            fn from(value: restate_types::invocation::Header) -> Self {
                Self {
                    name: value.name.to_string(),
                    value: value.value.to_string(),
                }
            }
        }

        impl From<GenerationalNodeId> for super::GenerationalNodeId {
            fn from(value: GenerationalNodeId) -> Self {
                super::GenerationalNodeId {
                    id: value.raw_id(),
                    generation: value.generation(),
                }
            }
        }

        impl From<super::GenerationalNodeId> for GenerationalNodeId {
            fn from(value: super::GenerationalNodeId) -> Self {
                GenerationalNodeId::new(value.id, value.generation)
            }
        }

        impl TryFrom<JournalEntry> for crate::journal_table::JournalEntry {
            type Error = ConversionError;

            fn try_from(value: JournalEntry) -> Result<Self, ConversionError> {
                let journal_entry = match value
                    .kind
                    .ok_or_else(|| ConversionError::missing_field("kind"))?
                {
                    Kind::Entry(journal_entry) => crate::journal_table::JournalEntry::Entry(
                        restate_types::journal::enriched::EnrichedRawEntry::try_from(
                            journal_entry,
                        )?,
                    ),
                    Kind::CompletionResult(completion_result) => {
                        crate::journal_table::JournalEntry::Completion(
                            restate_types::journal::CompletionResult::try_from(completion_result)?,
                        )
                    }
                };

                Ok(journal_entry)
            }
        }

        impl From<crate::journal_table::JournalEntry> for JournalEntry {
            fn from(value: crate::journal_table::JournalEntry) -> Self {
                match value {
                    crate::journal_table::JournalEntry::Entry(entry) => JournalEntry::from(entry),
                    crate::journal_table::JournalEntry::Completion(completion) => {
                        JournalEntry::from(completion)
                    }
                }
            }
        }

        impl From<restate_types::journal::enriched::EnrichedRawEntry> for JournalEntry {
            fn from(value: restate_types::journal::enriched::EnrichedRawEntry) -> Self {
                JournalEntry {
                    kind: Some(Kind::Entry(value.into())),
                }
            }
        }

        impl From<restate_types::journal::CompletionResult> for JournalEntry {
            fn from(value: restate_types::journal::CompletionResult) -> Self {
                let completion_result = CompletionResult::from(value);

                JournalEntry {
                    kind: Some(Kind::CompletionResult(completion_result)),
                }
            }
        }

        impl TryFrom<journal_entry::Entry> for restate_types::journal::enriched::EnrichedRawEntry {
            type Error = ConversionError;

            fn try_from(value: journal_entry::Entry) -> Result<Self, ConversionError> {
                let journal_entry::Entry { header, raw_entry } = value;

                let header = restate_types::journal::enriched::EnrichedEntryHeader::try_from(
                    header.ok_or_else(|| ConversionError::missing_field("header"))?,
                )?;

                Ok(restate_types::journal::enriched::EnrichedRawEntry::new(
                    header, raw_entry,
                ))
            }
        }

        impl From<restate_types::journal::enriched::EnrichedRawEntry> for journal_entry::Entry {
            fn from(value: restate_types::journal::enriched::EnrichedRawEntry) -> Self {
                let (header, entry) = value.into_inner();
                journal_entry::Entry {
                    header: Some(EnrichedEntryHeader::from(header)),
                    raw_entry: entry,
                }
            }
        }

        impl TryFrom<CompletionResult> for restate_types::journal::CompletionResult {
            type Error = ConversionError;

            fn try_from(value: CompletionResult) -> Result<Self, ConversionError> {
                let result = match value
                    .result
                    .ok_or_else(|| ConversionError::missing_field("result"))?
                {
                    completion_result::Result::Empty(_) => {
                        restate_types::journal::CompletionResult::Empty
                    }
                    completion_result::Result::Success(success) => {
                        restate_types::journal::CompletionResult::Success(success.value)
                    }
                    completion_result::Result::Failure(failure) => {
                        let failure_message = ByteString::try_from(failure.message)
                            .map_err(ConversionError::invalid_data);

                        restate_types::journal::CompletionResult::Failure(
                            failure.error_code.into(),
                            failure_message?,
                        )
                    }
                };

                Ok(result)
            }
        }

        impl From<restate_types::journal::CompletionResult> for CompletionResult {
            fn from(value: restate_types::journal::CompletionResult) -> Self {
                let result = match value {
                    restate_types::journal::CompletionResult::Empty => {
                        completion_result::Result::Empty(Empty {})
                    }
                    restate_types::journal::CompletionResult::Success(value) => {
                        completion_result::Result::Success(Success { value })
                    }
                    restate_types::journal::CompletionResult::Failure(error_code, message) => {
                        completion_result::Result::Failure(Failure {
                            error_code: error_code.into(),
                            message: message.into_bytes(),
                        })
                    }
                };

                CompletionResult {
                    result: Some(result),
                }
            }
        }

        impl TryFrom<EnrichedEntryHeader> for restate_types::journal::enriched::EnrichedEntryHeader {
            type Error = ConversionError;

            fn try_from(value: EnrichedEntryHeader) -> Result<Self, ConversionError> {
                // By definition of requires_ack, if it reached the journal storage then
                // either there is one in-flight stream that already got notified of this entry ack,
                // or there are no in-flight streams and the entry won't need any ack because it's in the replayed journal.

                let enriched_header = match value
                    .kind
                    .ok_or_else(|| ConversionError::missing_field("kind"))?
                {
                    enriched_entry_header::Kind::Input(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Input {}
                    }
                    enriched_entry_header::Kind::Output(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Output {}
                    }
                    enriched_entry_header::Kind::GetState(get_state) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::GetState {
                            is_completed: get_state.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::SetState(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::SetState {}
                    }
                    enriched_entry_header::Kind::ClearState(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::ClearState {}
                    }
                    enriched_entry_header::Kind::ClearAllState(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::ClearAllState {}
                    }
                    enriched_entry_header::Kind::GetStateKeys(get_state_keys) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::GetStateKeys {
                            is_completed: get_state_keys.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::GetPromise(get_promise) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::GetPromise {
                            is_completed: get_promise.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::PeekPromise(peek_promise) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::PeekPromise {
                            is_completed: peek_promise.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::CompletePromise(complete_promise) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::CompletePromise {
                            is_completed: complete_promise.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::Sleep(sleep) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Sleep {
                            is_completed: sleep.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::Invoke(invoke) => {
                        let enrichment_result = Option::<
                            restate_types::journal::enriched::CallEnrichmentResult,
                        >::try_from(
                            invoke.resolution_result.ok_or_else(|| {
                                ConversionError::missing_field("resolution_result")
                            })?,
                        )?;

                        restate_types::journal::enriched::EnrichedEntryHeader::Call {
                            is_completed: invoke.is_completed,
                            enrichment_result,
                        }
                    }
                    enriched_entry_header::Kind::BackgroundCall(background_call) => {
                        let enrichment_result =
                            restate_types::journal::enriched::CallEnrichmentResult::try_from(
                                background_call.resolution_result.ok_or_else(|| {
                                    ConversionError::missing_field("resolution_result")
                                })?,
                            )?;

                        restate_types::journal::enriched::EnrichedEntryHeader::OneWayCall {
                            enrichment_result,
                        }
                    }
                    enriched_entry_header::Kind::Awakeable(awakeable) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Awakeable {
                            is_completed: awakeable.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::CompleteAwakeable(CompleteAwakeable {
                        invocation_id,
                        entry_index,
                    }) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::CompleteAwakeable {
                            enrichment_result: AwakeableEnrichmentResult {
                                invocation_id: restate_types::identifiers::InvocationId::try_from(
                                    invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )
                                .map_err(ConversionError::invalid_data)?,
                                entry_index,
                            },
                        }
                    }
                    enriched_entry_header::Kind::SideEffect(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Run {}
                    }
                    enriched_entry_header::Kind::CancelInvocation(_) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::CancelInvocation {}
                    }
                    enriched_entry_header::Kind::GetCallInvocationId(entry) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::GetCallInvocationId {
                            is_completed: entry.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::AttachInvocation(entry) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::AttachInvocation {
                            is_completed: entry.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::GetInvocationOutput(entry) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::GetInvocationOutput {
                            is_completed: entry.is_completed,
                        }
                    }
                    enriched_entry_header::Kind::Custom(custom) => {
                        restate_types::journal::enriched::EnrichedEntryHeader::Custom {
                            code: u16::try_from(custom.code)
                                .map_err(ConversionError::invalid_data)?,
                        }
                    }
                };

                Ok(enriched_header)
            }
        }

        impl From<restate_types::journal::enriched::EnrichedEntryHeader> for EnrichedEntryHeader {
            fn from(value: restate_types::journal::enriched::EnrichedEntryHeader) -> Self {
                // No need to write down the requires_ack field for any of the entries because
                // when reading an entry from storage, we never need to send the ack back for it.

                let kind = match value {
                    restate_types::journal::enriched::EnrichedEntryHeader::Input { .. } => {
                        enriched_entry_header::Kind::Input(Input {})
                    }
                    restate_types::journal::enriched::EnrichedEntryHeader::Output { .. } => {
                        enriched_entry_header::Kind::Output(Output {})
                    }
                    restate_types::journal::enriched::EnrichedEntryHeader::GetState {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::GetState(GetState { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::SetState { .. } => {
                        enriched_entry_header::Kind::SetState(SetState {})
                    }
                    restate_types::journal::enriched::EnrichedEntryHeader::ClearState {
                        ..
                    } => enriched_entry_header::Kind::ClearState(ClearState {}),
                    restate_types::journal::enriched::EnrichedEntryHeader::GetStateKeys {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::GetStateKeys(GetStateKeys { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::ClearAllState {
                        ..
                    } => enriched_entry_header::Kind::ClearAllState(ClearAllState {}),
                    restate_types::journal::enriched::EnrichedEntryHeader::Sleep {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::Sleep(Sleep { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::Call {
                        is_completed,
                        enrichment_result,
                        ..
                    } => enriched_entry_header::Kind::Invoke(Invoke {
                        is_completed,
                        resolution_result: Some(InvocationResolutionResult::from(
                            enrichment_result,
                        )),
                    }),
                    restate_types::journal::enriched::EnrichedEntryHeader::OneWayCall {
                        enrichment_result,
                        ..
                    } => enriched_entry_header::Kind::BackgroundCall(BackgroundCall {
                        resolution_result: Some(BackgroundCallResolutionResult::from(
                            enrichment_result,
                        )),
                    }),
                    restate_types::journal::enriched::EnrichedEntryHeader::Awakeable {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::Awakeable(Awakeable { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::CompleteAwakeable {
                        enrichment_result,
                        ..
                    } => enriched_entry_header::Kind::CompleteAwakeable(CompleteAwakeable {
                        invocation_id: Some(InvocationId::from(enrichment_result.invocation_id)),
                        entry_index: enrichment_result.entry_index,
                    }),
                    restate_types::journal::enriched::EnrichedEntryHeader::Run { .. } => {
                        enriched_entry_header::Kind::SideEffect(SideEffect {})
                    }
                    restate_types::journal::enriched::EnrichedEntryHeader::Custom {
                        code, ..
                    } => enriched_entry_header::Kind::Custom(Custom {
                        code: u32::from(code),
                    }),
                    restate_types::journal::enriched::EnrichedEntryHeader::GetPromise {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::GetPromise(GetPromise { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::PeekPromise {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::PeekPromise(PeekPromise { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::CompletePromise {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::CompletePromise(CompletePromise {
                        is_completed,
                    }),
                    restate_types::journal::enriched::EnrichedEntryHeader::CancelInvocation {
                        ..
                    } => enriched_entry_header::Kind::CancelInvocation(CancelInvocation {}),
                    restate_types::journal::enriched::EnrichedEntryHeader::GetCallInvocationId {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::GetCallInvocationId(GetCallInvocationId { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::AttachInvocation {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::AttachInvocation(AttachInvocation { is_completed }),
                    restate_types::journal::enriched::EnrichedEntryHeader::GetInvocationOutput {
                        is_completed,
                        ..
                    } => enriched_entry_header::Kind::GetInvocationOutput(GetInvocationOutput { is_completed }),
                };

                EnrichedEntryHeader { kind: Some(kind) }
            }
        }

        impl TryFrom<InvocationResolutionResult>
            for Option<restate_types::journal::enriched::CallEnrichmentResult>
        {
            type Error = ConversionError;

            fn try_from(value: InvocationResolutionResult) -> Result<Self, ConversionError> {
                let result = match value
                    .result
                    .ok_or_else(|| ConversionError::missing_field("result"))?
                {
                    invocation_resolution_result::Result::None(_) => None,
                    invocation_resolution_result::Result::Success(success) => {
                        let invocation_id = restate_types::identifiers::InvocationId::try_from(
                            success
                                .invocation_id
                                .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                        )?;

                        let invocation_target =
                            restate_types::invocation::InvocationTarget::try_from(
                                success.invocation_target.ok_or_else(|| {
                                    ConversionError::missing_field("invocation_target")
                                })?,
                            )?;

                        let span_context = span_context_or_empty(success.span_context)?;

                        let completion_retention_time = Some(std::time::Duration::try_from(
                            success.completion_retention_time.unwrap_or_default(),
                        )?);

                        Some(restate_types::journal::enriched::CallEnrichmentResult {
                            invocation_id,
                            invocation_target,
                            span_context,
                            completion_retention_time,
                        })
                    }
                };

                Ok(result)
            }
        }

        impl From<Option<restate_types::journal::enriched::CallEnrichmentResult>>
            for InvocationResolutionResult
        {
            fn from(value: Option<restate_types::journal::enriched::CallEnrichmentResult>) -> Self {
                let result = match value {
                    None => invocation_resolution_result::Result::None(()),
                    Some(resolution_result) => {
                        let restate_types::journal::enriched::CallEnrichmentResult {
                            invocation_id,
                            invocation_target,
                            span_context,
                            completion_retention_time,
                        } = resolution_result;

                        invocation_resolution_result::Result::Success(
                            invocation_resolution_result::Success {
                                invocation_id: Some(InvocationId::from(invocation_id)),
                                invocation_target: Some(invocation_target.into()),
                                span_context: Some(SpanContext::from(span_context)),
                                completion_retention_time: Some(Duration::from(
                                    completion_retention_time.unwrap_or_default(),
                                )),
                            },
                        )
                    }
                };

                InvocationResolutionResult {
                    result: Some(result),
                }
            }
        }

        impl TryFrom<BackgroundCallResolutionResult>
            for restate_types::journal::enriched::CallEnrichmentResult
        {
            type Error = ConversionError;

            fn try_from(value: BackgroundCallResolutionResult) -> Result<Self, ConversionError> {
                let invocation_id = restate_types::identifiers::InvocationId::try_from(
                    value
                        .invocation_id
                        .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                )?;

                let invocation_target = restate_types::invocation::InvocationTarget::try_from(
                    value
                        .invocation_target
                        .ok_or_else(|| ConversionError::missing_field("invocation_target"))?,
                )?;
                let span_context = span_context_or_empty(value.span_context)?;

                let completion_retention_time = Some(std::time::Duration::try_from(
                    value.completion_retention_time.unwrap_or_default(),
                )?);

                Ok(restate_types::journal::enriched::CallEnrichmentResult {
                    invocation_id,
                    span_context,
                    invocation_target,
                    completion_retention_time,
                })
            }
        }

        impl From<restate_types::journal::enriched::CallEnrichmentResult>
            for BackgroundCallResolutionResult
        {
            fn from(value: restate_types::journal::enriched::CallEnrichmentResult) -> Self {
                BackgroundCallResolutionResult {
                    invocation_id: Some(InvocationId::from(value.invocation_id)),
                    invocation_target: Some(value.invocation_target.into()),
                    span_context: Some(SpanContext::from(value.span_context)),
                    completion_retention_time: Some(Duration::from(
                        value.completion_retention_time.unwrap_or_default(),
                    )),
                }
            }
        }

        impl TryFrom<entry::CallOrSendCommandMetadata> for journal_v2::raw::CallOrSendMetadata {
            type Error = ConversionError;

            fn try_from(value: entry::CallOrSendCommandMetadata) -> Result<Self, Self::Error> {
                let invocation_id = restate_types::identifiers::InvocationId::try_from(
                    value
                        .invocation_id
                        .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                )?;

                let invocation_target = restate_types::invocation::InvocationTarget::try_from(
                    value
                        .invocation_target
                        .ok_or_else(|| ConversionError::missing_field("invocation_target"))?,
                )?;
                let span_context = span_context_or_empty(value.span_context)?;

                let completion_retention_duration = std::time::Duration::try_from(
                    value.completion_retention_duration.unwrap_or_default(),
                )?;
                let journal_retention_duration = std::time::Duration::try_from(
                    value.journal_retention_duration.unwrap_or_default(),
                )?;

                Ok(journal_v2::raw::CallOrSendMetadata {
                    invocation_id,
                    span_context,
                    invocation_target,
                    completion_retention_duration,
                    journal_retention_duration,
                    protocol_family: protocol_family_from_pb(value.protocol_family)?,
                })
            }
        }

        impl From<journal_v2::raw::CallOrSendMetadata> for entry::CallOrSendCommandMetadata {
            fn from(value: journal_v2::raw::CallOrSendMetadata) -> Self {
                entry::CallOrSendCommandMetadata {
                    invocation_id: Some(InvocationId::from(value.invocation_id)),
                    invocation_target: Some(value.invocation_target.into()),
                    span_context: Some(SpanContext::from(value.span_context)),
                    completion_retention_duration: Some(Duration::from(
                        value.completion_retention_duration,
                    )),
                    journal_retention_duration: Some(Duration::from(
                        value.journal_retention_duration,
                    )),
                    protocol_family: protocol_family_to_pb(value.protocol_family),
                }
            }
        }

        impl TryFrom<EntryType> for journal_v2::EntryType {
            type Error = ConversionError;

            fn try_from(value: EntryType) -> Result<Self, Self::Error> {
                Ok(match value {
                    EntryType::Unknown => {
                        return Err(ConversionError::unexpected_enum_variant(
                            "ty",
                            EntryType::Unknown,
                        ));
                    }
                    EntryType::InputCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::Input)
                    }
                    EntryType::OutputCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::Output)
                    }
                    EntryType::RunCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::Run)
                    }
                    EntryType::CallCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::Call)
                    }
                    EntryType::OneWayCallCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::OneWayCall)
                    }
                    EntryType::SleepCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::Sleep)
                    }
                    EntryType::GetLazyStateCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyState)
                    }
                    EntryType::SetStateCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::SetState)
                    }
                    EntryType::ClearStateCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::ClearState)
                    }
                    EntryType::ClearAllStateCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::ClearAllState)
                    }
                    EntryType::GetLazyStateKeysCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyStateKeys)
                    }
                    EntryType::GetEagerStateCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetEagerState)
                    }
                    EntryType::GetEagerStateKeysCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetEagerStateKeys)
                    }
                    EntryType::GetPromiseCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetPromise)
                    }
                    EntryType::PeekPromiseCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::PeekPromise)
                    }
                    EntryType::CompletePromiseCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::CompletePromise)
                    }
                    EntryType::SendSignalCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::SendSignal)
                    }
                    EntryType::AttachInvocationCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::AttachInvocation)
                    }
                    EntryType::GetInvocationOutputCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::GetInvocationOutput)
                    }
                    EntryType::CompleteAwakeableCommand => {
                        journal_v2::EntryType::Command(journal_v2::CommandType::CompleteAwakeable)
                    }
                    EntryType::Signal => {
                        journal_v2::EntryType::Notification(journal_v2::NotificationType::Signal)
                    }
                    EntryType::GetLazyStateCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetLazyState,
                        ),
                    ),
                    EntryType::GetLazyStateKeysCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetLazyStateKeys,
                        ),
                    ),
                    EntryType::GetPromiseCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetPromise,
                        ),
                    ),
                    EntryType::PeekPromiseCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::PeekPromise,
                        ),
                    ),
                    EntryType::CompletePromiseCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::CompletePromise,
                        ),
                    ),
                    EntryType::SleepCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Sleep),
                    ),
                    EntryType::CallInvocationIdCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::CallInvocationId,
                        ),
                    ),
                    EntryType::CallCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Call),
                    ),
                    EntryType::RunCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Run),
                    ),
                    EntryType::AttachInvocationCompletion => journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::AttachInvocation,
                        ),
                    ),
                    EntryType::GetInvocationOutputCompletion => {
                        journal_v2::EntryType::Notification(
                            journal_v2::NotificationType::Completion(
                                journal_v2::CompletionType::GetInvocationOutput,
                            ),
                        )
                    }
                })
            }
        }

        impl From<journal_v2::EntryType> for EntryType {
            fn from(value: journal_v2::EntryType) -> Self {
                match value {
                    journal_v2::EntryType::Command(journal_v2::CommandType::Input) => {
                        EntryType::InputCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::Run) => {
                        EntryType::RunCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::Call) => {
                        EntryType::CallCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::OneWayCall) => {
                        EntryType::OneWayCallCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::Sleep) => {
                        EntryType::SleepCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::Output) => {
                        EntryType::OutputCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyState) => {
                        EntryType::GetLazyStateCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::SetState) => {
                        EntryType::SetStateCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::ClearState) => {
                        EntryType::ClearStateCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::ClearAllState) => {
                        EntryType::ClearAllStateCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyStateKeys) => {
                        EntryType::GetLazyStateKeysCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::GetEagerState) => {
                        EntryType::GetEagerStateCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::GetEagerStateKeys) => {
                        EntryType::GetEagerStateKeysCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::GetPromise) => {
                        EntryType::GetPromiseCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::PeekPromise) => {
                        EntryType::PeekPromiseCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::CompletePromise) => {
                        EntryType::CompletePromiseCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::SendSignal) => {
                        EntryType::SendSignalCommand
                    }
                    journal_v2::EntryType::Command(journal_v2::CommandType::AttachInvocation) => {
                        EntryType::AttachInvocationCommand
                    }
                    journal_v2::EntryType::Command(
                        journal_v2::CommandType::GetInvocationOutput,
                    ) => EntryType::GetInvocationOutputCommand,
                    journal_v2::EntryType::Command(journal_v2::CommandType::CompleteAwakeable) => {
                        EntryType::CompleteAwakeableCommand
                    }
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetLazyState,
                        ),
                    ) => EntryType::GetLazyStateCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetLazyStateKeys,
                        ),
                    ) => EntryType::GetLazyStateKeysCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetPromise,
                        ),
                    ) => EntryType::GetPromiseCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::PeekPromise,
                        ),
                    ) => EntryType::PeekPromiseCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::CompletePromise,
                        ),
                    ) => EntryType::CompletePromiseCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Sleep),
                    ) => EntryType::SleepCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::CallInvocationId,
                        ),
                    ) => EntryType::CallInvocationIdCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Call),
                    ) => EntryType::CallCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(journal_v2::CompletionType::Run),
                    ) => EntryType::RunCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::AttachInvocation,
                        ),
                    ) => EntryType::AttachInvocationCompletion,
                    journal_v2::EntryType::Notification(
                        journal_v2::NotificationType::Completion(
                            journal_v2::CompletionType::GetInvocationOutput,
                        ),
                    ) => EntryType::GetInvocationOutputCompletion,
                    journal_v2::EntryType::Notification(journal_v2::NotificationType::Signal) => {
                        EntryType::Signal
                    }
                }
            }
        }

        impl TryFrom<RelatedBlob> for restate_types::blob::RelatedBlob {
            type Error = ConversionError;

            fn try_from(value: RelatedBlob) -> Result<Self, Self::Error> {
                Ok(Self {
                    id: BlobId::try_from(&value.id[..])
                        .map_err(|err| ConversionError::InvalidData(err.into()))?,
                    size: value.size,
                })
            }
        }

        impl From<restate_types::blob::RelatedBlob> for RelatedBlob {
            fn from(value: restate_types::blob::RelatedBlob) -> Self {
                RelatedBlob {
                    id: Bytes::copy_from_slice(value.id.as_bytes()),
                    size: value.size,
                }
            }
        }

        impl TryFrom<EntryLite> for crate::journal_table_v2::StoredEntryLite {
            type Error = ConversionError;

            fn try_from(value: EntryLite) -> Result<Self, Self::Error> {
                Ok(Self {
                    content_blob: value.content_blob.map(TryInto::try_into).transpose()?,
                })
            }
        }

        impl From<crate::journal_table_v2::StoredEntryLite> for EntryLite {
            fn from(value: crate::journal_table_v2::StoredEntryLite) -> Self {
                EntryLite {
                    content_blob: value.content_blob.map(Into::into),
                }
            }
        }

        impl TryFrom<Entry> for crate::journal_table_v2::StoredEntry {
            type Error = ConversionError;

            fn try_from(value: Entry) -> Result<Self, Self::Error> {
                let header =
                    restate_types::storage::StoredRawEntryHeader::new(value.append_time.into());

                let content = match value.payload {
                    // Empty content isn't encoded
                    None => StoredContent::Inline(Bytes::new()),
                    Some(entry::Payload::Content(content)) => StoredContent::Inline(content),
                    Some(entry::Payload::ContentBlob(blob)) => {
                        StoredContent::Blob(blob.try_into()?)
                    }
                };

                let metadata = match EntryType::try_from(value.ty)
                    .map_err(|e| ConversionError::unexpected_enum_variant("ty", e.0))?
                    .try_into()?
                {
                    journal_v2::EntryType::Notification(ty) => {
                        let id = match value
                            .notification_id
                            .ok_or_else(|| ConversionError::missing_field("notification_id"))?
                        {
                            entry::NotificationId::CompletionIdx(c) => {
                                journal_v2::NotificationId::CompletionId(c)
                            }
                            entry::NotificationId::SignalIdx(c) => {
                                journal_v2::NotificationId::SignalIndex(c)
                            }
                            entry::NotificationId::SignalName(s) => {
                                journal_v2::NotificationId::SignalName(s.into())
                            }
                        };

                        let result =
                            NotificationResultVariant::try_from(value.notification_result_variant)
                                .map_err(|e| {
                                    ConversionError::unexpected_enum_variant(
                                        "notification_result_variant",
                                        e.0,
                                    )
                                })?;

                        RawEntryMetadata::Notification {
                            ty,
                            id,
                            result: result.into(),
                        }
                    }
                    journal_v2::EntryType::Command(ty @ journal_v2::CommandType::Call)
                    | journal_v2::EntryType::Command(ty @ journal_v2::CommandType::OneWayCall) => {
                        RawEntryMetadata::Command {
                            ty,
                            specific: journal_v2::raw::RawCommandSpecificMetadata::CallOrSend(
                                Arc::new(journal_v2::raw::CallOrSendMetadata::try_from(
                                    value.call_or_send_command_metadata.ok_or_else(|| {
                                        ConversionError::missing_field(
                                            "call_command_journal_entry_additional_metadata",
                                        )
                                    })?,
                                )?),
                            ),
                        }
                    }
                    journal_v2::EntryType::Command(ty) => RawEntryMetadata::Command {
                        ty,
                        specific: journal_v2::raw::RawCommandSpecificMetadata::None,
                    },
                };

                Ok(crate::journal_table_v2::StoredEntry(
                    crate::journal_table_v2::StoredUnhydratedRawEntry::from_parts(
                        header, metadata, content,
                    ),
                ))
            }
        }

        impl From<crate::journal_table_v2::StoredEntry> for Entry {
            fn from(
                crate::journal_table_v2::StoredEntry(entry): crate::journal_table_v2::StoredEntry,
            ) -> Self {
                let ty = EntryType::from(entry.ty());
                let (header, metadata, content) = entry.into_parts();
                let append_time = header.append_time.into();

                let mut call_or_send_command_metadata: Option<entry::CallOrSendCommandMetadata> =
                    None;
                let mut notification_id: Option<entry::NotificationId> = None;
                let mut notification_result_variant: NotificationResultVariant =
                    NotificationResultVariant::Unknown;
                match metadata {
                    RawEntryMetadata::Command { specific, .. } => match specific {
                        journal_v2::raw::RawCommandSpecificMetadata::CallOrSend(
                            call_or_send_metadata,
                        ) => {
                            call_or_send_command_metadata =
                                Some(Arc::unwrap_or_clone(call_or_send_metadata).into())
                        }
                        journal_v2::raw::RawCommandSpecificMetadata::None => {}
                    },
                    RawEntryMetadata::Notification { id, result, .. } => {
                        notification_id = Some(match id {
                            journal_v2::NotificationId::CompletionId(c) => {
                                entry::NotificationId::CompletionIdx(c)
                            }
                            journal_v2::NotificationId::SignalIndex(c) => {
                                entry::NotificationId::SignalIdx(c)
                            }
                            journal_v2::NotificationId::SignalName(s) => {
                                entry::NotificationId::SignalName(s.into())
                            }
                        });

                        notification_result_variant = result.into();
                    }
                };

                Entry {
                    ty: ty.into(),
                    payload: Some(match content {
                        StoredContent::Blob(blob) => entry::Payload::ContentBlob(blob.into()),
                        StoredContent::Inline(content) => entry::Payload::Content(content),
                    }),
                    append_time,
                    call_or_send_command_metadata,
                    notification_id,
                    notification_result_variant: notification_result_variant.into(),
                }
            }
        }

        impl From<restate_types::invocation::AttachInvocationRequest>
            for outbox_message::AttachInvocationRequest
        {
            fn from(value: restate_types::invocation::AttachInvocationRequest) -> Self {
                let restate_types::invocation::AttachInvocationRequest {
                    block_on_inflight,
                    response_sink,
                    invocation_query,
                } = value;

                Self {
                    block_on_inflight,
                    query: Some(match invocation_query {
                        restate_types::invocation::InvocationQuery::Invocation(id) => {
                            outbox_message::attach_invocation_request::Query::InvocationId(
                                id.into(),
                            )
                        }
                        restate_types::invocation::InvocationQuery::IdempotencyId(id) => {
                            outbox_message::attach_invocation_request::Query::IdempotencyId(
                                id.into(),
                            )
                        }
                        restate_types::invocation::InvocationQuery::Workflow(id) => {
                            outbox_message::attach_invocation_request::Query::WorkflowId(id.into())
                        }
                    }),
                    response_sink: Some(Some(response_sink).into()),
                }
            }
        }

        impl TryFrom<outbox_message::AttachInvocationRequest>
            for restate_types::invocation::AttachInvocationRequest
        {
            type Error = ConversionError;

            fn try_from(
                value: outbox_message::AttachInvocationRequest,
            ) -> Result<Self, Self::Error> {
                let outbox_message::AttachInvocationRequest {
                    block_on_inflight,
                    response_sink,
                    query,
                } = value;

                Ok(
                    Self {
                        invocation_query: match query
                            .ok_or_else(|| ConversionError::missing_field("query"))?
                        {
                            outbox_message::attach_invocation_request::Query::InvocationId(id) => {
                                restate_types::invocation::InvocationQuery::Invocation(
                                    id.try_into()?,
                                )
                            }
                            outbox_message::attach_invocation_request::Query::IdempotencyId(id) => {
                                restate_types::invocation::InvocationQuery::IdempotencyId(
                                    id.try_into()?,
                                )
                            }
                            outbox_message::attach_invocation_request::Query::WorkflowId(id) => {
                                restate_types::invocation::InvocationQuery::Workflow(id.try_into()?)
                            }
                        },
                        block_on_inflight,
                        response_sink: Option::<
                            restate_types::invocation::ServiceInvocationResponseSink,
                        >::try_from(
                            response_sink
                                .ok_or_else(|| ConversionError::missing_field("response_sink"))?,
                        )
                        .transpose()
                        .ok_or_else(|| ConversionError::missing_field("response_sink"))??,
                    },
                )
            }
        }

        impl From<restate_types::invocation::InvocationResponse>
            for outbox_message::OutboxServiceInvocationResponse
        {
            fn from(value: restate_types::invocation::InvocationResponse) -> Self {
                let restate_types::invocation::InvocationResponse { target, result } = value;

                OutboxServiceInvocationResponse {
                    entry_index: target.caller_completion_id,
                    invocation_id: Some(InvocationId::from(target.caller_id)),
                    response_result: Some(ResponseResult::from(result)),
                }
            }
        }

        impl TryFrom<outbox_message::OutboxServiceInvocationResponse>
            for restate_types::invocation::InvocationResponse
        {
            type Error = ConversionError;

            fn try_from(
                value: outbox_message::OutboxServiceInvocationResponse,
            ) -> Result<Self, Self::Error> {
                let outbox_message::OutboxServiceInvocationResponse {
                    entry_index,
                    invocation_id,
                    response_result,
                } = value;

                Ok(Self {
                    target: restate_types::invocation::JournalCompletionTarget {
                        caller_id: restate_types::identifiers::InvocationId::try_from(
                            invocation_id
                                .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                        )?,
                        caller_completion_id: entry_index,
                    },
                    result: restate_types::invocation::ResponseResult::try_from(
                        response_result
                            .ok_or_else(|| ConversionError::missing_field("response_result"))?,
                    )?,
                })
            }
        }

        impl From<restate_types::invocation::NotifySignalRequest> for outbox_message::NotifySignal {
            fn from(value: restate_types::invocation::NotifySignalRequest) -> Self {
                let restate_types::invocation::NotifySignalRequest {
                    invocation_id,
                    signal,
                } = value;

                Self {
                    invocation_id: Some(InvocationId::from(invocation_id)),
                    signal_id: Some(match signal.id {
                        journal_v2::SignalId::Index(idx) => {
                            outbox_message::notify_signal::SignalId::Idx(idx)
                        }
                        journal_v2::SignalId::Name(name) => {
                            outbox_message::notify_signal::SignalId::Name(name.to_string())
                        }
                    }),
                    result: Some(match signal.result {
                        journal_v2::SignalResult::Void => {
                            outbox_message::notify_signal::Result::None(())
                        }
                        journal_v2::SignalResult::Success(b) => {
                            outbox_message::notify_signal::Result::Success(b)
                        }
                        journal_v2::SignalResult::Failure(f) => {
                            outbox_message::notify_signal::Result::Failure(
                                outbox_message::notify_signal::Failure {
                                    error_code: f.code.into(),
                                    message: f.message.into(),
                                    metadata: f.metadata.into_iter().map(Into::into).collect(),
                                },
                            )
                        }
                    }),
                }
            }
        }

        impl TryFrom<outbox_message::NotifySignal> for restate_types::invocation::NotifySignalRequest {
            type Error = ConversionError;

            fn try_from(value: outbox_message::NotifySignal) -> Result<Self, Self::Error> {
                let outbox_message::NotifySignal {
                    invocation_id,
                    signal_id,
                    result,
                } = value;

                Ok(Self {
                    invocation_id: restate_types::identifiers::InvocationId::try_from(
                        expect_or_fail!(invocation_id)?,
                    )?,
                    signal: journal_v2::Signal::new(
                        match expect_or_fail!(signal_id)? {
                            outbox_message::notify_signal::SignalId::Idx(idx) => {
                                journal_v2::SignalId::Index(idx)
                            }
                            outbox_message::notify_signal::SignalId::Name(name) => {
                                journal_v2::SignalId::Name(name.into())
                            }
                        },
                        match expect_or_fail!(result)? {
                            outbox_message::notify_signal::Result::None(_) => {
                                journal_v2::SignalResult::Void
                            }
                            outbox_message::notify_signal::Result::Success(b) => {
                                journal_v2::SignalResult::Success(b)
                            }
                            outbox_message::notify_signal::Result::Failure(
                                outbox_message::notify_signal::Failure {
                                    error_code,
                                    message,
                                    metadata,
                                },
                            ) => journal_v2::SignalResult::Failure(journal_v2::Failure {
                                code: error_code.into(),
                                message: message.into(),
                                metadata: metadata.into_iter().map(Into::into).collect(),
                            }),
                        },
                    ),
                })
            }
        }

        impl TryFrom<OutboxMessage> for crate::outbox_table::OutboxMessage {
            type Error = ConversionError;

            fn try_from(value: OutboxMessage) -> Result<Self, ConversionError> {
                let result = match value
                    .outbox_message
                    .ok_or_else(|| ConversionError::missing_field("outbox_message"))?
                {
                    outbox_message::OutboxMessage::ServiceInvocationCase(service_invocation) => {
                        crate::outbox_table::OutboxMessage::ServiceInvocation(Box::new(
                            restate_types::invocation::ServiceInvocation::try_from(
                                service_invocation.service_invocation.ok_or_else(|| {
                                    ConversionError::missing_field("service_invocation")
                                })?,
                            )?,
                        ))
                    }
                    outbox_message::OutboxMessage::ServiceInvocationResponse(
                        invocation_response,
                    ) => crate::outbox_table::OutboxMessage::ServiceResponse(
                        invocation_response.try_into()?,
                    ),
                    outbox_message::OutboxMessage::Kill(outbox_kill) => {
                        crate::outbox_table::OutboxMessage::InvocationTermination(
                            InvocationTermination {
                                invocation_id: restate_types::identifiers::InvocationId::try_from(
                                    outbox_kill.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                                flavor: TerminationFlavor::Kill,
                                response_sink: None,
                            },
                        )
                    }
                    outbox_message::OutboxMessage::Cancel(outbox_cancel) => {
                        crate::outbox_table::OutboxMessage::InvocationTermination(
                            InvocationTermination {
                                invocation_id: restate_types::identifiers::InvocationId::try_from(
                                    outbox_cancel.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                                flavor: TerminationFlavor::Cancel,
                                response_sink: None,
                            },
                        )
                    }
                    outbox_message::OutboxMessage::AttachInvocationRequest(
                        attach_invocation_request,
                    ) => crate::outbox_table::OutboxMessage::AttachInvocation(
                        attach_invocation_request.try_into()?,
                    ),
                    outbox_message::OutboxMessage::NotifySignal(notify_signal) => {
                        crate::outbox_table::OutboxMessage::NotifySignal(notify_signal.try_into()?)
                    }
                    outbox_message::OutboxMessage::Opaque(opaque) => {
                        let msg = crate::outbox_table::OpaqueMessage {
                            partition_key: opaque.partition_key,
                            codec: u8::try_from(opaque.codec)
                                .map_err(|_| {
                                    ConversionError::InvalidData(anyhow!(
                                        "codec value does not fit u8"
                                    ))
                                })?
                                .try_into()
                                .map_err(|_| {
                                    ConversionError::UnexpectedEnumVariant(
                                        "codec",
                                        opaque.codec as i32,
                                    )
                                })?,
                            kind: u16::try_from(opaque.kind).map_err(|_| {
                                ConversionError::UnexpectedEnumVariant("kind", opaque.kind as i32)
                            })?,
                            message: opaque.message,
                        };

                        crate::outbox_table::OutboxMessage::Opaque(msg)
                    }
                };

                Ok(result)
            }
        }

        impl From<crate::outbox_table::OutboxMessage> for OutboxMessage {
            fn from(value: crate::outbox_table::OutboxMessage) -> Self {
                let outbox_message = match value {
                    crate::outbox_table::OutboxMessage::ServiceInvocation(service_invocation) => {
                        outbox_message::OutboxMessage::ServiceInvocationCase(
                            OutboxServiceInvocation {
                                service_invocation: Some(ServiceInvocation::from(
                                    service_invocation,
                                )),
                            },
                        )
                    }
                    crate::outbox_table::OutboxMessage::ServiceResponse(invocation_response) => {
                        outbox_message::OutboxMessage::ServiceInvocationResponse(
                            OutboxServiceInvocationResponse {
                                entry_index: invocation_response.target.caller_completion_id,
                                invocation_id: Some(InvocationId::from(
                                    invocation_response.target.caller_id,
                                )),
                                response_result: Some(ResponseResult::from(
                                    invocation_response.result,
                                )),
                            },
                        )
                    }
                    crate::outbox_table::OutboxMessage::InvocationTermination(
                        invocation_termination,
                    ) => {
                        debug_assert!(
                            invocation_termination.response_sink.is_none(),
                            "Response sink is unsupported for outbox messages"
                        );
                        match invocation_termination.flavor {
                            TerminationFlavor::Kill => {
                                outbox_message::OutboxMessage::Kill(OutboxKill {
                                    invocation_id: Some(InvocationId::from(
                                        invocation_termination.invocation_id,
                                    )),
                                })
                            }
                            TerminationFlavor::Cancel => {
                                outbox_message::OutboxMessage::Cancel(OutboxCancel {
                                    invocation_id: Some(InvocationId::from(
                                        invocation_termination.invocation_id,
                                    )),
                                })
                            }
                        }
                    }
                    crate::outbox_table::OutboxMessage::AttachInvocation(
                        attach_invocation_request,
                    ) => outbox_message::OutboxMessage::AttachInvocationRequest(
                        attach_invocation_request.into(),
                    ),
                    crate::outbox_table::OutboxMessage::NotifySignal(notify_signal) => {
                        outbox_message::OutboxMessage::NotifySignal(notify_signal.into())
                    }
                    crate::outbox_table::OutboxMessage::Opaque(opaque) => {
                        outbox_message::OutboxMessage::Opaque(outbox_message::Opaque {
                            partition_key: opaque.partition_key,
                            kind: opaque.kind as u32,
                            codec: u8::from(opaque.codec).into(),
                            message: opaque.message,
                        })
                    }
                };

                OutboxMessage {
                    outbox_message: Some(outbox_message),
                }
            }
        }

        impl TryFrom<ResponseResult> for restate_types::invocation::ResponseResult {
            type Error = ConversionError;

            fn try_from(value: ResponseResult) -> Result<Self, ConversionError> {
                let result = match value
                    .response_result
                    .ok_or_else(|| ConversionError::missing_field("response_result"))?
                {
                    response_result::ResponseResult::ResponseSuccess(success) => {
                        restate_types::invocation::ResponseResult::Success(success.value)
                    }
                    response_result::ResponseResult::ResponseFailure(failure) => {
                        // we should be able to turn the incoming Bytes into a String without a copy
                        let failure_message = Vec::<u8>::from(failure.failure_message);
                        let failure_message = String::from_utf8(failure_message)
                            .map_err(ConversionError::invalid_data)?;
                        restate_types::invocation::ResponseResult::Failure(
                            InvocationError::new(failure.failure_code, failure_message)
                                .with_metadata_vec(
                                    failure
                                        .failure_metadata
                                        .into_iter()
                                        .map(|m| (m.key, m.value))
                                        .collect(),
                                ),
                        )
                    }
                };

                Ok(result)
            }
        }

        impl TryFrom<ResponseResult> for ResponseResultRef {
            type Error = ConversionError;

            fn try_from(value: ResponseResult) -> Result<Self, ConversionError> {
                let result = match value
                    .response_result
                    .ok_or_else(|| ConversionError::missing_field("response_result"))?
                {
                    response_result::ResponseResult::ResponseSuccess(success) => {
                        Self::Success(success.value)
                    }
                    response_result::ResponseResult::ResponseFailure(failure) => {
                        // we should be able to turn the incoming Bytes into a String without a copy
                        let failure_message = Vec::<u8>::from(failure.failure_message);
                        let failure_message = String::from_utf8(failure_message)
                            .map_err(ConversionError::invalid_data)?;
                        Self::Failure(
                            InvocationError::new(failure.failure_code, failure_message)
                                .with_metadata_vec(
                                    failure
                                        .failure_metadata
                                        .into_iter()
                                        .map(|m| (m.key, m.value))
                                        .collect(),
                                ),
                        )
                    }
                };

                Ok(result)
            }
        }

        impl From<restate_types::invocation::ResponseResult> for ResponseResult {
            fn from(value: restate_types::invocation::ResponseResult) -> Self {
                let response_result = match value {
                    restate_types::invocation::ResponseResult::Success(value) => {
                        response_result::ResponseResult::ResponseSuccess(ResponseSuccess { value })
                    }
                    restate_types::invocation::ResponseResult::Failure(err) => {
                        response_result::ResponseResult::ResponseFailure(ResponseFailure {
                            failure_code: err.code().into(),
                            failure_message: Bytes::copy_from_slice(err.message().as_ref()),
                            failure_metadata: err
                                .metadata
                                .into_iter()
                                .map(|(key, value)| FailureMetadata { key, value })
                                .collect(),
                        })
                    }
                };

                ResponseResult {
                    response_result: Some(response_result),
                }
            }
        }

        impl ResponseResultRef {
            fn into_output(self) -> CompletedOutput {
                match self {
                    Self::Success(bytes) => CompletedOutput::Result(ResponseResult {
                        response_result: Some(response_result::ResponseResult::ResponseSuccess(
                            ResponseSuccess { value: bytes },
                        )),
                    }),
                    Self::Failure(err) => CompletedOutput::Result(ResponseResult {
                        response_result: Some(response_result::ResponseResult::ResponseFailure(
                            ResponseFailure {
                                failure_code: err.code().into(),
                                failure_message: Bytes::copy_from_slice(err.message().as_ref()),
                                failure_metadata: err
                                    .metadata
                                    .into_iter()
                                    .map(|(key, value)| FailureMetadata { key, value })
                                    .collect(),
                            },
                        )),
                    }),
                    Self::Completed(invocation_status_table::CompletedResult {
                        blob_id,
                        status,
                    }) => {
                        let (completion_status, failure_status_code, failure_message) = match status
                        {
                            invocation_status_table::CompletionStatus::Success => {
                                (CompletionStatus::Success, None, None)
                            }
                            invocation_status_table::CompletionStatus::Failure {
                                code,
                                message,
                            } => (
                                CompletionStatus::Failure,
                                Some(code.into()),
                                Some(message.into()),
                            ),
                        };
                        CompletedOutput::Blob(OutputBlob {
                            blob_id: Bytes::copy_from_slice(blob_id.as_bytes()),
                            completion_status: completion_status.into(),
                            failure_status_code,
                            failure_message,
                        })
                    }
                }
            }

            fn create(output: Option<CompletedOutput>) -> Result<Self, ConversionError> {
                let blob = match expect_or_fail!(output)? {
                    CompletedOutput::Result(result) => return result.try_into(),
                    CompletedOutput::Blob(blob) => blob,
                };
                let completion_status = CompletionStatus::try_from(blob.completion_status)
                    .map_err(|err| {
                        ConversionError::UnexpectedEnumVariant("completion_status", err.0)
                    })?;
                let status = match completion_status {
                    CompletionStatus::Success => invocation_status_table::CompletionStatus::Success,
                    CompletionStatus::Failure => {
                        let OutputBlob {
                            failure_status_code,
                            failure_message,
                            ..
                        } = blob;
                        invocation_status_table::CompletionStatus::Failure {
                            code: expect_or_fail!(failure_status_code)?.into(),
                            message: failure_message.unwrap_or_default().into(),
                        }
                    }
                };
                let blob_id = BlobId::try_from(&blob.blob_id[..])
                    .map_err(|err| ConversionError::InvalidData(anyhow!("blob_id: {err}")))?;

                Ok(Self::Completed(invocation_status_table::CompletedResult {
                    blob_id,
                    status,
                }))
            }
        }

        impl TryFrom<Timer> for crate::timer_table::Timer {
            type Error = ConversionError;

            fn try_from(value: Timer) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .value
                        .ok_or_else(|| ConversionError::missing_field("value"))?
                    {
                        timer::Value::CompleteSleepEntry(cse) => {
                            crate::timer_table::Timer::CompleteJournalEntry(
                                restate_types::identifiers::InvocationId::try_from(
                                    cse.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                                cse.entry_index,
                            )
                        }
                        timer::Value::Invoke(si) => crate::timer_table::Timer::Invoke(Box::new(
                            restate_types::invocation::ServiceInvocation::try_from(si)?,
                        )),
                        timer::Value::ScheduledInvoke(id) => crate::timer_table::Timer::NeoInvoke(
                            restate_types::identifiers::InvocationId::try_from(id)?,
                        ),
                        timer::Value::CleanInvocationStatus(clean_invocation_status) => {
                            crate::timer_table::Timer::CleanInvocationStatus(
                                restate_types::identifiers::InvocationId::try_from(
                                    clean_invocation_status.invocation_id.ok_or_else(|| {
                                        ConversionError::missing_field("invocation_id")
                                    })?,
                                )?,
                            )
                        }
                    },
                )
            }
        }

        impl From<crate::timer_table::Timer> for Timer {
            fn from(value: crate::timer_table::Timer) -> Self {
                Timer {
                    value: Some(match value {
                        crate::timer_table::Timer::CompleteJournalEntry(
                            invocation_id,
                            entry_index,
                        ) => timer::Value::CompleteSleepEntry(timer::CompleteSleepEntry {
                            invocation_id: Some(InvocationId::from(invocation_id)),
                            entry_index,
                        }),
                        crate::timer_table::Timer::NeoInvoke(invocation_id) => {
                            timer::Value::ScheduledInvoke(InvocationId::from(invocation_id))
                        }
                        crate::timer_table::Timer::Invoke(si) => {
                            timer::Value::Invoke(ServiceInvocation::from(si))
                        }
                        crate::timer_table::Timer::CleanInvocationStatus(invocation_id) => {
                            timer::Value::CleanInvocationStatus(timer::CleanInvocationStatus {
                                invocation_id: Some(InvocationId::from(invocation_id)),
                            })
                        }
                    }),
                }
            }
        }

        impl From<crate::deduplication_table::DedupSequenceNumber> for DedupSequenceNumber {
            fn from(value: crate::deduplication_table::DedupSequenceNumber) -> Self {
                match value {
                    crate::deduplication_table::DedupSequenceNumber::Sn(sn) => {
                        DedupSequenceNumber {
                            variant: Some(Variant::SequenceNumber(sn)),
                        }
                    }
                    crate::deduplication_table::DedupSequenceNumber::Esn(esn) => {
                        DedupSequenceNumber {
                            variant: Some(Variant::EpochSequenceNumber(EpochSequenceNumber::from(
                                esn,
                            ))),
                        }
                    }
                }
            }
        }

        impl TryFrom<DedupSequenceNumber> for crate::deduplication_table::DedupSequenceNumber {
            type Error = ConversionError;

            fn try_from(value: DedupSequenceNumber) -> Result<Self, ConversionError> {
                Ok(
                    match value
                        .variant
                        .ok_or_else(|| ConversionError::missing_field("variant"))?
                    {
                        Variant::SequenceNumber(sn) => {
                            crate::deduplication_table::DedupSequenceNumber::Sn(sn)
                        }
                        Variant::EpochSequenceNumber(esn) => {
                            crate::deduplication_table::DedupSequenceNumber::Esn(
                                crate::deduplication_table::EpochSequenceNumber::try_from(esn)?,
                            )
                        }
                    },
                )
            }
        }

        impl From<crate::deduplication_table::EpochSequenceNumber> for EpochSequenceNumber {
            fn from(value: crate::deduplication_table::EpochSequenceNumber) -> Self {
                EpochSequenceNumber {
                    leader_epoch: value.leader_epoch.into(),
                    sequence_number: value.sequence_number,
                }
            }
        }

        impl TryFrom<EpochSequenceNumber> for crate::deduplication_table::EpochSequenceNumber {
            type Error = ConversionError;

            fn try_from(value: EpochSequenceNumber) -> Result<Self, ConversionError> {
                Ok(crate::deduplication_table::EpochSequenceNumber {
                    leader_epoch: value.leader_epoch.into(),
                    sequence_number: value.sequence_number,
                })
            }
        }

        impl From<std::time::Duration> for Duration {
            fn from(value: std::time::Duration) -> Self {
                Duration {
                    secs: value.as_secs(),
                    nanos: value.subsec_nanos(),
                }
            }
        }

        impl TryFrom<Duration> for std::time::Duration {
            type Error = ConversionError;

            fn try_from(value: Duration) -> Result<Self, ConversionError> {
                Ok(std::time::Duration::new(value.secs, value.nanos))
            }
        }

        impl From<crate::promise_table::Promise> for Promise {
            fn from(value: crate::promise_table::Promise) -> Self {
                match value.state {
                    crate::promise_table::PromiseState::Completed(e) => Promise {
                        state: Some(promise::State::CompletedState(promise::CompletedState {
                            result: Some(e.into()),
                        })),
                    },
                    crate::promise_table::PromiseState::NotCompleted(listeners) => Promise {
                        state: Some(promise::State::NotCompletedState(
                            promise::NotCompletedState {
                                listening_journal_entries: listeners
                                    .into_iter()
                                    .map(Into::into)
                                    .collect(),
                            },
                        )),
                    },
                }
            }
        }

        impl TryFrom<Promise> for crate::promise_table::Promise {
            type Error = ConversionError;

            fn try_from(value: Promise) -> Result<Self, ConversionError> {
                Ok(crate::promise_table::Promise {
                    state: match value
                        .state
                        .ok_or_else(|| ConversionError::missing_field("state"))?
                    {
                        promise::State::CompletedState(s) => {
                            crate::promise_table::PromiseState::Completed(
                                s.result
                                    .ok_or_else(|| ConversionError::missing_field("result"))?
                                    .try_into()?,
                            )
                        }
                        promise::State::NotCompletedState(s) => {
                            crate::promise_table::PromiseState::NotCompleted(
                                s.listening_journal_entries
                                    .into_iter()
                                    .map(TryInto::try_into)
                                    .collect::<Result<Vec<_>, _>>()?,
                            )
                        }
                    },
                })
            }
        }

        impl From<RestateVersion> for restate_types::SemanticRestateVersion {
            fn from(value: RestateVersion) -> Self {
                Self::parse(&value.version).unwrap_or_default()
            }
        }

        impl From<restate_types::SemanticRestateVersion> for RestateVersion {
            fn from(value: restate_types::SemanticRestateVersion) -> Self {
                RestateVersion {
                    version: value.to_string(),
                }
            }
        }

        impl From<crate::fsm_table::SequenceNumber> for SequenceNumber {
            fn from(value: crate::fsm_table::SequenceNumber) -> Self {
                SequenceNumber {
                    sequence_number: value.into(),
                }
            }
        }

        impl From<SequenceNumber> for crate::fsm_table::SequenceNumber {
            fn from(value: SequenceNumber) -> Self {
                Self::from(value.sequence_number)
            }
        }

        impl From<crate::fsm_table::PartitionDurability> for PartitionDurability {
            fn from(value: crate::fsm_table::PartitionDurability) -> Self {
                PartitionDurability {
                    durable_point: Some(SequenceNumber {
                        sequence_number: value.durable_point.as_u64(),
                    }),
                    modification_time: value.modification_time.as_u64(),
                }
            }
        }

        impl From<PartitionDurability> for crate::fsm_table::PartitionDurability {
            fn from(value: PartitionDurability) -> Self {
                crate::fsm_table::PartitionDurability {
                    durable_point: Lsn::from(
                        value.durable_point.unwrap_or_default().sequence_number,
                    ),
                    modification_time: MillisSinceEpoch::new(value.modification_time),
                }
            }
        }

        impl From<crate::journal_table_v2::JournalEntryIndex> for JournalEntryIndex {
            fn from(value: crate::journal_table_v2::JournalEntryIndex) -> Self {
                Self {
                    entry_index: value.into(),
                }
            }
        }

        impl From<JournalEntryIndex> for crate::journal_table_v2::JournalEntryIndex {
            fn from(value: JournalEntryIndex) -> Self {
                Self::from(value.entry_index)
            }
        }

        impl From<crate::journal_table_v2::NotificationEntryIndex> for NotificationEntryIndex {
            fn from(value: crate::journal_table_v2::NotificationEntryIndex) -> Self {
                Self {
                    entry_index: value.entry_index,
                    result_variant: NotificationResultVariant::from(value.result_variant).into(),
                }
            }
        }

        impl TryFrom<NotificationEntryIndex> for crate::journal_table_v2::NotificationEntryIndex {
            type Error = ConversionError;

            fn try_from(value: NotificationEntryIndex) -> Result<Self, Self::Error> {
                Ok(Self {
                    entry_index: value.entry_index,
                    result_variant: NotificationResultVariant::try_from(value.result_variant)
                        .map_err(|err| {
                            ConversionError::unexpected_enum_variant("result_variant", err.0)
                        })?
                        .into(),
                })
            }
        }

        impl From<RawNotificationResultVariant> for NotificationResultVariant {
            fn from(value: RawNotificationResultVariant) -> Self {
                match value {
                    RawNotificationResultVariant::Unknown => NotificationResultVariant::Unknown,
                    RawNotificationResultVariant::Void => NotificationResultVariant::Void,
                    RawNotificationResultVariant::Value => NotificationResultVariant::Value,
                    RawNotificationResultVariant::Failure => NotificationResultVariant::Failure,
                    RawNotificationResultVariant::InvocationId => {
                        NotificationResultVariant::InvocationId
                    }
                    RawNotificationResultVariant::StateKeys => NotificationResultVariant::StateKeys,
                }
            }
        }

        impl From<NotificationResultVariant> for RawNotificationResultVariant {
            fn from(value: NotificationResultVariant) -> Self {
                match value {
                    NotificationResultVariant::Unknown => RawNotificationResultVariant::Unknown,
                    NotificationResultVariant::Void => RawNotificationResultVariant::Void,
                    NotificationResultVariant::Value => RawNotificationResultVariant::Value,
                    NotificationResultVariant::Failure => RawNotificationResultVariant::Failure,
                    NotificationResultVariant::InvocationId => {
                        RawNotificationResultVariant::InvocationId
                    }
                    NotificationResultVariant::StateKeys => RawNotificationResultVariant::StateKeys,
                }
            }
        }

        impl From<CombinatorType> for super::CombinatorType {
            fn from(value: CombinatorType) -> Self {
                match value {
                    CombinatorType::Unknown => Self::Unknown,
                    CombinatorType::FirstCompleted => Self::FirstCompleted,
                    CombinatorType::AllCompleted => Self::AllCompleted,
                    CombinatorType::FirstSucceededOrAllFailed => Self::FirstSucceededOrAllFailed,
                    CombinatorType::AllSucceededOrFirstFailed => Self::AllSucceededOrFirstFailed,
                }
            }
        }

        impl From<super::CombinatorType> for CombinatorType {
            fn from(value: super::CombinatorType) -> Self {
                match value {
                    super::CombinatorType::Unknown => Self::Unknown,
                    super::CombinatorType::FirstCompleted => Self::FirstCompleted,
                    super::CombinatorType::AllCompleted => Self::AllCompleted,
                    super::CombinatorType::FirstSucceededOrAllFailed => {
                        Self::FirstSucceededOrAllFailed
                    }
                    super::CombinatorType::AllSucceededOrFirstFailed => {
                        Self::AllSucceededOrFirstFailed
                    }
                }
            }
        }

        impl From<UnresolvedFuture> for super::Future {
            fn from(value: UnresolvedFuture) -> Self {
                let (combinator, notifications, nested) = value.split();

                let mut f = Self {
                    combinator_type: super::CombinatorType::from(combinator).into(),
                    nested_futures: nested.into_iter().map(Into::into).collect(),
                    ..Default::default()
                };

                for notif in notifications {
                    match notif {
                        NotificationId::CompletionId(v) => f.waiting_completions.push(v),
                        NotificationId::SignalIndex(v) => f.waiting_signals.push(v),
                        NotificationId::SignalName(v) => f.waiting_named_signals.push(v.into()),
                    }
                }

                f
            }
        }

        impl TryFrom<super::Future> for UnresolvedFuture {
            type Error = ConversionError;
            fn try_from(value: super::Future) -> Result<Self, Self::Error> {
                let super::Future {
                    combinator_type,
                    nested_futures,
                    waiting_completions,
                    waiting_named_signals,
                    waiting_signals,
                } = value;

                let combinator: CombinatorType = super::CombinatorType::try_from(combinator_type)
                    .map_err(|v| ConversionError::unexpected_enum_variant("combinator_type", v.0))?
                    .into();

                let notifications = waiting_completions
                    .into_iter()
                    .map(NotificationId::for_completion)
                    .chain(
                        waiting_signals
                            .into_iter()
                            .map(SignalId::for_index)
                            .map(NotificationId::for_signal),
                    )
                    .chain(
                        waiting_named_signals
                            .into_iter()
                            .map(|s| SignalId::for_name(s.into()))
                            .map(NotificationId::for_signal),
                    );

                let mut builder = UnresolvedFuture::builder(combinator).futures(notifications);

                for fut in nested_futures {
                    builder = builder.future(UnresolvedFuture::try_from(fut)?);
                }

                builder.build().map_err(ConversionError::invalid_data)
            }
        }

        fn protocol_family_from_pb(
            value: i32,
        ) -> Result<restate_types::service_protocol::ProtocolFamily, ConversionError> {
            match super::ProtocolFamily::try_from(value)
                .map_err(|_| ConversionError::unexpected_enum_variant("protocol_family", value))?
            {
                super::ProtocolFamily::DurableExecution => {
                    Ok(restate_types::service_protocol::ProtocolFamily::DurableExecution)
                }
                super::ProtocolFamily::ExplicitRecovery => {
                    Ok(restate_types::service_protocol::ProtocolFamily::ExplicitRecovery)
                }
            }
        }

        fn protocol_family_to_pb(value: restate_types::service_protocol::ProtocolFamily) -> i32 {
            match value {
                restate_types::service_protocol::ProtocolFamily::DurableExecution => {
                    super::ProtocolFamily::DurableExecution as i32
                }
                restate_types::service_protocol::ProtocolFamily::ExplicitRecovery => {
                    super::ProtocolFamily::ExplicitRecovery as i32
                }
            }
        }

        fn restate_version_from_pb(restate_version: String) -> restate_types::RestateVersion {
            if restate_version.is_empty() {
                restate_types::RestateVersion::unknown()
            } else {
                restate_types::RestateVersion::new(restate_version)
            }
        }
    }

    pub mod lazy {
        use std::fmt::Display;

        use bytes::Bytes;
        use prost::Message;
        use restate_types::journal_v2::UnresolvedFuture;
        use restate_types::vqueues::VQueueId;
        use restate_types::{
            errors::ConversionError,
            identifiers::{DeploymentId, InvocationId, SubscriptionId},
            invocation::ServiceType,
            service_protocol::ServiceProtocolVersion,
        };

        use crate::protobuf_types::v1::invocation_status_v2::OutputBlob;
        use crate::protobuf_types::v1::response_result;
        use crate::protobuf_types::v1::{
            InvocationTarget, Source, SpanContextLite,
            pb_conversion::{expect_or_fail, try_bytes_into_trace_id},
            source,
        };

        fn merge_bytes_zerocopy<'a>(
            wire_type: prost::encoding::WireType,
            value: &mut &'a [u8],
            buf: &mut &'a [u8],
        ) -> Result<(), prost::DecodeError> {
            use prost::encoding::*;
            check_wire_type(WireType::LengthDelimited, wire_type)?;
            let len = decode_varint(buf)?;
            if len > buf.len() as u64 {
                #[allow(deprecated)]
                return Err(prost::DecodeError::new("buffer underflow"));
            }
            let len = len as usize;

            (*value, *buf) = buf.split_at(len);
            Ok(())
        }

        #[derive(Debug, Default)]
        pub struct InvocationStatusV2Lazy<'a> {
            pub inner: super::InvocationStatusV2Lazy,
            // 2
            pub invocation_target_lazy: Option<&'a [u8]>,
            // 3
            pub source_lazy: Option<&'a [u8]>,
            // 4
            pub span_context_lazy: Option<&'a [u8]>,
            // 11
            pub completion_retention_duration_lazy: Option<&'a [u8]>,
            // 12
            pub idempotency_key: Option<&'a [u8]>,
            // 15
            pub deployment_id: Option<&'a [u8]>,
            // 18
            pub result_lazy: Option<&'a [u8]>,
            // 29
            pub journal_retention_duration_lazy: Option<&'a [u8]>,
            // 30
            pub created_using_restate_version: &'a [u8],
            // 34
            pub vqueue_id: Option<&'a [u8]>,
            // 35
            pub limit_key: &'a [u8],
            // 39
            pub output_blob_lazy: Option<&'a [u8]>,
        }

        impl<'a> InvocationStatusV2Lazy<'a> {
            pub fn merge(&mut self, mut buf: &'a [u8]) -> Result<(), prost::DecodeError> {
                let ctx = prost::encoding::DecodeContext::default();
                while !buf.is_empty() {
                    let (tag, wire_type) = prost::encoding::decode_key(&mut buf)?;
                    self.merge_field(tag, wire_type, &mut buf, ctx.clone())?;
                }

                Ok(())
            }

            fn merge_field<'b>(
                &mut self,
                tag: u32,
                wire_type: ::prost::encoding::wire_type::WireType,
                buf: &'b mut &'a [u8],
                ctx: ::prost::encoding::DecodeContext,
            ) -> ::core::result::Result<(), ::prost::DecodeError> {
                const STRUCT_NAME: &str = "InvocationStatusV2Lazy";
                match tag {
                    2u32 => {
                        let value = &mut self.invocation_target_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "invocation_target_lazy");
                                error
                            },
                        )
                    }
                    3u32 => {
                        let value = &mut self.source_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "source_lazy");
                                error
                            },
                        )
                    }
                    4u32 => {
                        let value = &mut self.span_context_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "span_context_lazy");
                                error
                            },
                        )
                    }
                    11u32 => {
                        let value = &mut self.completion_retention_duration_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "completion_retention_duration_lazy");
                                error
                            },
                        )
                    }
                    12u32 => {
                        let value = &mut self.idempotency_key;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "idempotency_key");
                                error
                            },
                        )
                    }
                    15u32 => {
                        let value = &mut self.deployment_id;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "deployment_id");
                                error
                            },
                        )
                    }
                    18u32 => {
                        let value = &mut self.result_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "result_lazy");
                                error
                            },
                        )
                    }
                    29u32 => {
                        let value = &mut self.journal_retention_duration_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "journal_retention_duration_lazy");
                                error
                            },
                        )
                    }
                    30u32 => {
                        let value = &mut self.created_using_restate_version;
                        merge_bytes_zerocopy(wire_type, value, buf).map_err(|mut error| {
                            error.push(STRUCT_NAME, "created_using_restate_version");
                            error
                        })
                    }
                    34u32 => {
                        let value = &mut self.vqueue_id;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "vqueue_id");
                                error
                            },
                        )
                    }
                    35u32 => {
                        let value = &mut self.limit_key;
                        merge_bytes_zerocopy(wire_type, value, buf).map_err(|mut error| {
                            error.push(STRUCT_NAME, "limit_key");
                            error
                        })
                    }
                    39u32 => {
                        let value = &mut self.output_blob_lazy;
                        merge_bytes_zerocopy(wire_type, value.get_or_insert_default(), buf).map_err(
                            |mut error| {
                                error.push(STRUCT_NAME, "output_blob_lazy");
                                error
                            },
                        )
                    }
                    _ => prost::Message::merge_field(&mut self.inner, tag, wire_type, buf, ctx),
                }
            }

            pub fn vqueue_id(&'a self) -> Option<VQueueId> {
                self.vqueue_id
                    .map(|buf| VQueueId::from_raw_bytes(&mut &buf[..]))
            }

            /// The output of a completed invocation stored in the blob table, `None` if the
            /// output is inlined ([`Self::response_result`]).
            pub fn output_blob(&self) -> Result<Option<OutputBlob>, ConversionError> {
                self.output_blob_lazy
                    .map(|buf| {
                        OutputBlob::decode(buf)
                            .map_err(|_| ConversionError::invalid_data_static("output_blob"))
                    })
                    .transpose()
            }

            pub fn limit_key_fmt(&'a self) -> Option<impl std::fmt::Display + 'a> {
                if self.limit_key.is_empty() {
                    None
                } else {
                    Some(StrFormatter(self.limit_key))
                }
            }

            pub fn service_protocol_version(
                &self,
            ) -> std::result::Result<std::option::Option<ServiceProtocolVersion>, ConversionError>
            {
                match self.inner.service_protocol_version {
                    Some(service_protocol_version) => {
                        ServiceProtocolVersion::try_from(service_protocol_version)
                            .map_err(|_| {
                                ConversionError::invalid_data_static("service_protocol_version")
                            })
                            .map(Some)
                    }
                    None => Ok(None),
                }
            }

            pub fn invocation_target(
                &self,
            ) -> std::result::Result<Option<InvocationTargetLazy<'a>>, ConversionError>
            {
                use super::invocation_status_v2::Status;
                match self.inner.status() {
                    Status::Scheduled
                    | Status::Inboxed
                    | Status::Invoked
                    | Status::Suspended
                    | Status::Paused
                    | Status::Completed => {}
                    Status::UnknownStatus => return Ok(None),
                }

                let invocation_target = self.invocation_target_lazy.as_ref();
                let invocation_target = expect_or_fail!(invocation_target)?;

                let mut target = InvocationTargetLazy::default();
                target
                    .merge(invocation_target)
                    .map_err(|_| ConversionError::invalid_data_static("invocation_target"))?;
                Ok(Some(target))
            }

            pub fn source(&self) -> std::result::Result<source::Source, ConversionError> {
                use super::invocation_status_v2::Status;
                match self.inner.status() {
                    Status::Scheduled
                    | Status::Inboxed
                    | Status::Invoked
                    | Status::Suspended
                    | Status::Paused
                    | Status::Completed => {}
                    Status::UnknownStatus => {
                        return Err(ConversionError::invalid_data_static("status"));
                    }
                }

                let source = self.source_lazy;
                let source = expect_or_fail!(source)?;

                // almost of source is bytes (ids and the invocation target). if we provide the data as a slice,
                // prost will copy those fields out separately into bytes. if we instead
                // do one copy now, prost will make each field a shallow reference into one heap-allocated buffer.

                let source = Bytes::copy_from_slice(source);

                let source = Source::decode(source)
                    .map_err(|_| ConversionError::invalid_data_static("source"))?;

                source
                    .source
                    .ok_or_else(|| ConversionError::missing_field("source"))
            }

            pub fn trace_id(&self) -> Result<opentelemetry::trace::TraceId, ConversionError> {
                use ConversionError;
                // A missing span context means no trace, as `span_context_or_empty` reads it.
                let Some(span_context) = self.span_context_lazy else {
                    return Ok(opentelemetry::trace::TraceId::INVALID);
                };

                let span_context = SpanContextLite::decode(span_context)
                    .map_err(|_| ConversionError::invalid_data_static("span_context"))?;

                let trace_id = try_bytes_into_trace_id(span_context.trace_id.as_ref())
                    .map_err(|_| ConversionError::invalid_data_static("trace_id"))?;
                Ok(trace_id)
            }

            pub fn completion_retention_duration(
                &self,
            ) -> Result<std::time::Duration, ConversionError> {
                match self.completion_retention_duration_lazy {
                    Some(completion_retention_duration) => {
                        super::Duration::decode(completion_retention_duration).map_err(|_| {
                            ConversionError::invalid_data_static("completion_retention_duration")
                        })?
                    }
                    None => super::Duration::default(),
                }
                .try_into()
                .map_err(|_| ConversionError::invalid_data_static("completion_retention_duration"))
            }

            pub fn idempotency_key(&self) -> std::result::Result<Option<&str>, ConversionError> {
                self.idempotency_key
                    .map(str::from_utf8)
                    .transpose()
                    .map_err(|_| ConversionError::invalid_data_static("idempotency_key"))
            }

            pub fn deployment_id(
                &self,
            ) -> std::result::Result<Option<DeploymentId>, ConversionError> {
                use ConversionError;

                match self.deployment_id {
                    Some(deployment_id) => str::from_utf8(deployment_id)
                        .map_err(|_| ConversionError::invalid_data_static("deployment_id"))?
                        .parse()
                        .map_err(|_| ConversionError::invalid_data_static("deployment_id"))
                        .map(Some),
                    None => Ok(None),
                }
            }

            pub fn response_result(
                &self,
            ) -> Result<response_result::ResponseResult, ConversionError> {
                use ConversionError;

                let result = self.result_lazy.as_ref();
                let result = expect_or_fail!(result)?;

                let result = super::ResponseResult::decode(*result)
                    .map_err(|_| ConversionError::invalid_data_static("result"))?;

                let response_result = result.response_result.as_ref();
                let response_result = expect_or_fail!(response_result)?;

                Ok(response_result.clone())
            }

            pub fn journal_retention_duration(
                &self,
            ) -> Result<std::time::Duration, ConversionError> {
                match self.journal_retention_duration_lazy {
                    Some(journal_retention_duration) => {
                        super::Duration::decode(journal_retention_duration).map_err(|_| {
                            ConversionError::invalid_data_static("journal_retention_duration")
                        })?
                    }
                    None => super::Duration::default(),
                }
                .try_into()
                .map_err(|_| ConversionError::invalid_data_static("journal_retention_duration"))
            }

            pub fn created_using_restate_version(
                &self,
            ) -> std::result::Result<&str, ConversionError> {
                if self.created_using_restate_version.is_empty() {
                    Ok(restate_types::RestateVersion::UNKNOWN_STR)
                } else {
                    str::from_utf8(self.created_using_restate_version).map_err(|_| {
                        ConversionError::invalid_data_static("created_using_restate_version")
                    })
                }
            }

            pub fn awaiting_on(&self) -> std::result::Result<UnresolvedFuture, ConversionError> {
                super::Future {
                    waiting_completions: self.inner.waiting_for_completions.clone(),
                    waiting_signals: self.inner.waiting_for_signal_indexes.clone(),
                    waiting_named_signals: self.inner.waiting_for_signal_names.clone(),
                    combinator_type: self.inner.combinator_type,
                    nested_futures: self.inner.nested_futures.clone(),
                }
                .try_into()
                .map_err(|_| ConversionError::invalid_data_static("awaiting_on"))
            }
        }

        impl super::source::Service {
            pub fn invocation_target<'a>(
                &'a self,
            ) -> std::result::Result<InvocationTargetLazy<'a>, ConversionError> {
                // We convert to the lazy target type as thats where we have our helper methods
                self.invocation_target
                    .as_ref()
                    .map(InvocationTargetLazy::from)
                    .ok_or_else(|| ConversionError::missing_field("invocation_target"))
            }

            pub fn invocation_id(&self) -> std::result::Result<InvocationId, ConversionError> {
                InvocationId::try_from(
                    self.invocation_id
                        .as_ref()
                        .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                )
                .map_err(|_| ConversionError::invalid_data_static("invocation_id"))
            }
        }

        impl super::source::Subscription {
            pub fn subscription_id(&self) -> std::result::Result<SubscriptionId, ConversionError> {
                SubscriptionId::from_slice(self.subscription_id.as_ref())
                    .map_err(|_| ConversionError::invalid_data_static("subscription_id"))
            }
        }

        impl super::source::RestartAsNew {
            pub fn invocation_id(&self) -> std::result::Result<InvocationId, ConversionError> {
                InvocationId::try_from(
                    self.invocation_id
                        .as_ref()
                        .ok_or_else(|| ConversionError::missing_field("invocation_id"))?,
                )
                .map_err(|_| ConversionError::invalid_data_static("invocation_id"))
            }
        }

        #[derive(Debug, Default)]
        pub struct InvocationTargetLazy<'a> {
            // tag 1
            pub service_and_handler_ty: i32,
            // tag 2
            pub name: &'a [u8],
            // tag 3
            pub handler: &'a [u8],
            // tag 4
            pub key: &'a [u8],
            // tag 5
            pub scope: Option<&'a [u8]>,
        }

        impl<'a> InvocationTargetLazy<'a> {
            pub fn merge(&mut self, mut buf: &'a [u8]) -> Result<(), prost::DecodeError> {
                use prost::encoding::*;
                let ctx = prost::encoding::DecodeContext::default();
                while !buf.is_empty() {
                    let (tag, wire_type) = decode_key(&mut buf)?;
                    const STRUCT_NAME: &str = "InvocationTarget";
                    match tag {
                        1u32 => {
                            int32::merge(
                                wire_type,
                                &mut self.service_and_handler_ty,
                                &mut buf,
                                ctx.clone(),
                            )
                            .map_err(|mut error| {
                                error.push(STRUCT_NAME, "service_and_handler_ty");
                                error
                            })?;
                        }
                        2u32 => {
                            merge_bytes_zerocopy(wire_type, &mut self.name, &mut buf).map_err(
                                |mut error| {
                                    error.push(STRUCT_NAME, "name");
                                    error
                                },
                            )?;
                        }
                        3u32 => {
                            merge_bytes_zerocopy(wire_type, &mut self.handler, &mut buf).map_err(
                                |mut error| {
                                    error.push(STRUCT_NAME, "handler");
                                    error
                                },
                            )?;
                        }
                        4u32 => {
                            merge_bytes_zerocopy(wire_type, &mut self.key, &mut buf).map_err(
                                |mut error| {
                                    error.push(STRUCT_NAME, "key");
                                    error
                                },
                            )?;
                        }
                        5u32 => {
                            merge_bytes_zerocopy(
                                wire_type,
                                self.scope.get_or_insert_default(),
                                &mut buf,
                            )
                            .map_err(|mut error| {
                                error.push(STRUCT_NAME, "scope");
                                error
                            })?;
                        }
                        _ => {
                            skip_field(wire_type, tag, &mut buf, ctx.clone())?;
                        }
                    }
                }
                Ok(())
            }

            pub fn service_name(&self) -> &str {
                // Safety: Storage is trusted. Data is validated on the write path.
                unsafe { str::from_utf8_unchecked(self.name) }
            }

            pub fn key(&self) -> std::result::Result<Option<&str>, ConversionError> {
                use super::invocation_target::Ty;
                match Ty::try_from(self.service_and_handler_ty) {
                    Ok(
                        Ty::VirtualObjectExclusive
                        | Ty::VirtualObjectShared
                        | Ty::WorkflowWorkflow
                        | Ty::WorkflowShared,
                    ) => {
                        // Safety: Storage is trusted. Data is validated on the write path.
                        let key = unsafe { str::from_utf8_unchecked(self.key) };

                        Ok(Some(key))
                    }
                    Ok(Ty::Service) => Ok(None),
                    Err(_) | Ok(Ty::UnknownTy) => Err(ConversionError::invalid_data_static(
                        "service_and_handler_ty",
                    )),
                }
            }

            pub fn handler_name(&self) -> &str {
                // Safety: Storage is trusted. Data is validated on the write path.
                unsafe { str::from_utf8_unchecked(self.handler) }
            }

            pub fn service_ty(&self) -> Result<ServiceType, ConversionError> {
                use super::invocation_target::Ty;
                match Ty::try_from(self.service_and_handler_ty) {
                    Ok(Ty::Service) => Ok(ServiceType::Service),
                    Ok(Ty::VirtualObjectExclusive | Ty::VirtualObjectShared) => {
                        Ok(ServiceType::VirtualObject)
                    }
                    Ok(Ty::WorkflowWorkflow | Ty::WorkflowShared) => Ok(ServiceType::Workflow),
                    Err(_) | Ok(Ty::UnknownTy) => Err(ConversionError::invalid_data_static(
                        "service_and_handler_ty",
                    )),
                }
            }

            pub fn target_fmt(
                &'a self,
            ) -> std::result::Result<TargetFormatter<'a>, ConversionError> {
                let service_name = self.service_name();
                let key = self.key()?;
                let handler_name = self.handler_name();
                Ok(TargetFormatter(service_name, key, handler_name))
            }

            pub fn scope(&self) -> Option<&str> {
                // Safety: Storage is trusted. Data is validated on the write path.
                self.scope
                    .map(|buf| unsafe { str::from_utf8_unchecked(buf) })
            }
        }

        impl<'a> From<&'a InvocationTarget> for InvocationTargetLazy<'a> {
            fn from(value: &'a InvocationTarget) -> Self {
                Self {
                    service_and_handler_ty: value.service_and_handler_ty,
                    name: &value.name,
                    handler: &value.handler,
                    key: &value.key,
                    scope: value.scope.as_deref().map(|x| x.as_bytes()),
                }
            }
        }

        pub struct TargetFormatter<'a>(&'a str, Option<&'a str>, &'a str);

        impl<'a> Display for TargetFormatter<'a> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                if let Some(key) = self.1 {
                    write!(f, "{}/{}/{}", self.0, key, self.2)
                } else {
                    write!(f, "{}/{}", self.0, self.2)
                }
            }
        }

        struct StrFormatter<'a>(&'a [u8]);

        impl<'a> Display for StrFormatter<'a> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                // Safety: Storage is trusted. Data is validated on the write path.
                f.write_str(unsafe { str::from_utf8_unchecked(self.0) })
            }
        }
    }

    #[cfg(test)]
    mod no_trace_tests {
        use std::time::Duration;

        use bytes::Bytes;
        use opentelemetry::trace::{SpanId, TraceId};
        use prost::Message;
        use restate_types::identifiers::{InvocationId, PartitionProcessorRpcRequestId};
        use restate_types::invocation::{
            InvocationTarget, ServiceInvocationSpanContext, Source, SpanRelationCause,
        };
        use restate_types::journal::enriched::CallEnrichmentResult;
        use restate_types::journal_v2::raw::CallOrSendMetadata;
        use restate_types::journal_v2::{NotificationId, UnresolvedFuture};
        use restate_types::time::MillisSinceEpoch;

        use crate::invocation_status_table::{
            CompletedInvocation, InFlightInvocationMetadata, InboxedInvocation, InvocationStatus,
            JournalMetadata, PreFlightInvocationArgument, PreFlightInvocationJournal,
            PreFlightInvocationMetadata, ScheduledInvocation,
        };

        use super::lazy::InvocationStatusV2Lazy;
        use super::pb_conversion::try_bytes_into_trace_id;
        use super::{
            BackgroundCallResolutionResult, InvocationResolutionResult, InvocationStatusV2,
            ServiceInvocation, SpanContext, SpanRelation, entry, invocation_resolution_result,
            span_relation,
        };

        const TRACE_ID: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];

        #[test]
        fn trace_ids_are_sixteen_bytes_or_none() {
            assert_eq!(
                try_bytes_into_trace_id(&TRACE_ID[..]).unwrap(),
                TraceId::from_bytes(TRACE_ID)
            );
            assert_eq!(
                try_bytes_into_trace_id(&[0; 16][..]).unwrap(),
                TraceId::INVALID
            );
            assert_eq!(try_bytes_into_trace_id(&[][..]).unwrap(), TraceId::INVALID);

            assert!(try_bytes_into_trace_id(&TRACE_ID[..15]).is_err());
            assert!(try_bytes_into_trace_id(&[0; 17][..]).is_err());
        }

        /// Writers store no trace as 16 zero bytes. A span context that leaves them out
        /// encodes to nothing and reads back as the same empty context.
        #[test]
        fn span_context_without_trace_id_reads_as_empty() {
            let written = SpanContext::from(ServiceInvocationSpanContext::empty());
            assert_eq!(written.trace_id.as_ref(), &[0; 16]);
            assert_eq!(written.encoded_len(), 18);
            assert_eq!(
                ServiceInvocationSpanContext::try_from(written.clone()).unwrap(),
                ServiceInvocationSpanContext::empty()
            );

            let without_trace_id = SpanContext {
                trace_id: Bytes::new(),
                ..written
            };
            let encoded = without_trace_id.encode_to_vec();
            assert!(encoded.is_empty());
            assert_eq!(
                ServiceInvocationSpanContext::try_from(SpanContext::decode(&encoded[..]).unwrap())
                    .unwrap(),
                ServiceInvocationSpanContext::empty()
            );
        }

        #[test]
        fn linked_span_without_trace_id_reads_as_invalid() {
            let relation = SpanRelation {
                kind: Some(span_relation::Kind::Linked(span_relation::Linked {
                    trace_id: Bytes::new(),
                    span_id: 7,
                })),
            };
            assert_eq!(
                SpanRelationCause::try_from(relation).unwrap(),
                SpanRelationCause::Linked(TraceId::INVALID, SpanId::from_bytes(7u64.to_be_bytes()))
            );
        }

        /// Writers store every status's span context, even an empty one. A status that leaves it
        /// out reads the same, in every variant that keeps one.
        #[test]
        fn status_without_span_context_reads_as_empty() {
            let mut with_journal = PreFlightInvocationMetadata::mock();
            with_journal.input = PreFlightInvocationArgument::Journal(PreFlightInvocationJournal {
                journal_metadata: JournalMetadata::empty(),
                pinned_deployment: None,
            });
            let now = MillisSinceEpoch::now();

            for status in [
                InvocationStatus::Scheduled(
                    ScheduledInvocation::from_pre_flight_invocation_metadata(
                        PreFlightInvocationMetadata::mock(),
                        now,
                    ),
                ),
                InvocationStatus::Scheduled(
                    ScheduledInvocation::from_pre_flight_invocation_metadata(
                        with_journal.clone(),
                        now,
                    ),
                ),
                InvocationStatus::Inboxed(InboxedInvocation::from_pre_flight_invocation_metadata(
                    PreFlightInvocationMetadata::mock(),
                    1,
                    now,
                )),
                InvocationStatus::Inboxed(InboxedInvocation::from_pre_flight_invocation_metadata(
                    with_journal,
                    2,
                    now,
                )),
                InvocationStatus::Invoked(InFlightInvocationMetadata::mock()),
                InvocationStatus::Suspended {
                    metadata: InFlightInvocationMetadata::mock(),
                    awaiting_on: UnresolvedFuture::Single(NotificationId::for_completion(1)),
                },
                InvocationStatus::Paused(InFlightInvocationMetadata::mock()),
                InvocationStatus::Completed(CompletedInvocation::mock_neo()),
            ] {
                let written = InvocationStatusV2::from(status.clone());
                assert_eq!(
                    written.span_context,
                    Some(SpanContext::from(ServiceInvocationSpanContext::empty())),
                    "{status:?}"
                );
                // Scheduled and inboxed statuses read their span context in one place for an
                // input and another for a journal, told apart by whether the argument is stored.
                if let InvocationStatus::Scheduled(ScheduledInvocation { metadata })
                | InvocationStatus::Inboxed(InboxedInvocation { metadata, .. }) = &status
                {
                    assert_eq!(
                        written.argument.is_some(),
                        matches!(metadata.input, PreFlightInvocationArgument::Input(_)),
                        "{status:?}"
                    );
                }

                let without_span_context = InvocationStatusV2 {
                    span_context: None,
                    ..written.clone()
                };
                assert_eq!(
                    InvocationStatus::try_from(without_span_context).unwrap(),
                    InvocationStatus::try_from(written).unwrap(),
                    "{status:?}"
                );
            }
        }

        /// The other stored messages that keep a span context read a missing one as empty too.
        #[test]
        fn messages_without_span_context_read_as_empty() {
            let invocation_target = InvocationTarget::service("Greeter", "greet");
            let invocation_id = InvocationId::generate(&invocation_target, None);

            // Inbox, outbox and timer entries
            let invocation = restate_types::invocation::ServiceInvocation::initialize(
                invocation_id,
                invocation_target.clone(),
                Source::Ingress(PartitionProcessorRpcRequestId::default()),
            );
            let mut stored = ServiceInvocation::from(&invocation);
            assert!(stored.span_context.is_some());
            stored.span_context = None;
            assert_eq!(
                restate_types::invocation::ServiceInvocation::try_from(stored)
                    .unwrap()
                    .span_context,
                ServiceInvocationSpanContext::empty()
            );

            // Journal v2 call and send commands
            let call = CallOrSendMetadata {
                invocation_id,
                invocation_target,
                span_context: ServiceInvocationSpanContext::empty(),
                completion_retention_duration: Duration::ZERO,
                journal_retention_duration: Duration::ZERO,
                protocol_family: Default::default(),
            };
            let mut stored = entry::CallOrSendCommandMetadata::from(call.clone());
            assert!(stored.span_context.is_some());
            stored.span_context = None;
            assert_eq!(CallOrSendMetadata::try_from(stored.clone()).unwrap(), call);

            // Journal v1 call entries
            let background_call = BackgroundCallResolutionResult {
                invocation_id: stored.invocation_id.clone(),
                invocation_target: stored.invocation_target.clone(),
                span_context: None,
                completion_retention_time: None,
            };
            assert_eq!(
                CallEnrichmentResult::try_from(background_call)
                    .unwrap()
                    .span_context,
                ServiceInvocationSpanContext::empty()
            );
            let call = InvocationResolutionResult {
                result: Some(invocation_resolution_result::Result::Success(
                    invocation_resolution_result::Success {
                        invocation_id: stored.invocation_id,
                        invocation_target: stored.invocation_target,
                        span_context: None,
                        completion_retention_time: None,
                    },
                )),
            };
            assert_eq!(
                Option::<CallEnrichmentResult>::try_from(call)
                    .unwrap()
                    .unwrap()
                    .span_context,
                ServiceInvocationSpanContext::empty()
            );
        }

        /// The lazy reader behind the query tables, on encoded statuses.
        #[test]
        fn lazy_status_reads_a_missing_trace_as_invalid() {
            let written = InvocationStatusV2::from(InvocationStatus::Invoked(
                InFlightInvocationMetadata::mock(),
            ));
            let read_trace_id = |span_context: Option<SpanContext>| {
                let encoded = InvocationStatusV2 {
                    span_context,
                    ..written.clone()
                }
                .encode_to_vec();
                let mut status = InvocationStatusV2Lazy::default();
                status.merge(&encoded).unwrap();
                status.trace_id().unwrap()
            };

            let traced = SpanContext {
                trace_id: Bytes::from_static(&TRACE_ID),
                ..SpanContext::default()
            };
            assert_eq!(read_trace_id(Some(traced)), TraceId::from_bytes(TRACE_ID));
            // 16 zero bytes, as written today
            assert_eq!(
                read_trace_id(written.span_context.clone()),
                TraceId::INVALID
            );
            assert_eq!(
                read_trace_id(Some(SpanContext::default())),
                TraceId::INVALID
            );
            assert_eq!(read_trace_id(None), TraceId::INVALID);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use prost::Message;

    use restate_types::identifiers::DeploymentId;
    use restate_types::invocation::ServiceInvocation;
    use restate_types::journal_v2::UnresolvedFuture;
    use restate_types::service_protocol::ProtocolFamily;

    use super::v1;
    use crate::invocation_status_table::{
        CompletedInvocation, ExplicitRecoveryStatus, InFlightInvocationMetadata, InvocationStatus,
    };

    fn roundtrip(status: InvocationStatus) -> InvocationStatus {
        let bytes = v1::InvocationStatusV2::from(status).encode_to_vec();
        v1::InvocationStatusV2::decode(bytes.as_slice())
            .unwrap()
            .try_into()
            .unwrap()
    }

    #[test]
    fn explicit_recovery_status_roundtrip() {
        let explicit_recovery_status = ExplicitRecoveryStatus {
            pinned_deployment_id: Some(DeploymentId::new()),
            attempt: 3,
            next_result_id: NonZeroU32::new(300).unwrap(),
            cancelled: true,
            forwarded_notifications: 2,
            attempt_status:
                crate::invocation_status_table::ExplicitRecoveryAttemptStatus::NotRunning {
                    next_cause: Some(restate_types::journal_events::AttemptCause::WakeUp {
                        woken_by: restate_types::journal_events::WokenBy::Signal {
                            signal_name: "approved".to_owned(),
                        },
                    }),
                },
            awaited_recorded_results: [
                (
                    NonZeroU32::new(7).unwrap(),
                    restate_types::journal_events::RecordLevel::Summary,
                ),
                (
                    NonZeroU32::new(9).unwrap(),
                    restate_types::journal_events::RecordLevel::Full,
                ),
            ]
            .into(),
        };
        let metadata = InFlightInvocationMetadata {
            explicit_recovery: Some(explicit_recovery_status.clone()),
            ..InFlightInvocationMetadata::mock()
        };

        let invoked = InvocationStatus::Invoked(metadata.clone());
        assert_eq!(roundtrip(invoked.clone()), invoked);

        // A suspended explicit recovery invocation waits on nothing: the empty future must decode.
        let suspended = InvocationStatus::Suspended {
            metadata,
            awaiting_on: UnresolvedFuture::unknown_from_iter(std::iter::empty::<
                restate_types::journal_v2::NotificationId,
            >()),
        };
        let decoded = roundtrip(suspended);
        assert_eq!(decoded.explicit_recovery(), Some(&explicit_recovery_status));
        assert!(matches!(decoded, InvocationStatus::Suspended { .. }));

        let completed = InvocationStatus::Completed(CompletedInvocation {
            explicit_recovery: Some(explicit_recovery_status),
            ..CompletedInvocation::mock_neo()
        });
        assert_eq!(roundtrip(completed.clone()), completed);

        // Every cause of an attempt.
        {
            use restate_types::journal_events::{AttemptCause, WokenBy};

            for cause in [
                AttemptCause::First,
                AttemptCause::Retry,
                AttemptCause::Restart,
                AttemptCause::Resume,
                AttemptCause::WakeUp {
                    woken_by: WokenBy::Result { result_id: 4 },
                },
                AttemptCause::WakeUp {
                    woken_by: WokenBy::Cancel,
                },
            ] {
                let pb = v1::invocation_status_v2::ErAttemptCause::from(cause.clone());
                assert_eq!(AttemptCause::try_from(pb).unwrap(), cause);
            }
        }

        // An encoding without the field (any status written before it existed) is durable.
        let durable = InvocationStatus::Invoked(InFlightInvocationMetadata::mock());
        let pb = v1::InvocationStatusV2::from(durable.clone());
        assert!(!pb.explicit_recovery);
        assert_eq!(roundtrip(durable).explicit_recovery(), None);
    }

    #[test]
    fn service_invocation_protocol_family_roundtrip() {
        for family in [
            ProtocolFamily::DurableExecution,
            ProtocolFamily::ExplicitRecovery,
        ] {
            let si = ServiceInvocation {
                protocol_family: family,
                ..ServiceInvocation::mock()
            };
            let pb = v1::ServiceInvocation::from(si.clone());
            assert_eq!(ServiceInvocation::try_from(pb).unwrap(), si);
        }
    }
}
