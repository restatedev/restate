// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! This crate contains the code-generated structs of [service-protocol](https://github.com/restatedev/service-protocol) and the codec to use them.

#[cfg(feature = "discovery")]
pub mod discovery;
#[cfg(feature = "entry-codec")]
pub mod entry_codec;
#[cfg(feature = "message-codec")]
pub mod message_codec;
#[cfg(feature = "serdes")]
pub mod serdes;

#[allow(clippy::enum_variant_names)]
// We need to allow dead code because the entry-codec feature only uses a subset of the defined
// service protocol messages. Otherwise, crates depending only on this feature fail clippy.
#[allow(dead_code)]
pub mod proto {

    include!(concat!(env!("OUT_DIR"), "/dev.restate.service.protocol.rs"));

    // Preflight frames, named after the `{Variant}Message` convention of the message codec.
    pub use crate::preflight::{
        PreflightRequest as PreflightRequestMessage, PreflightResponse as PreflightResponseMessage,
    };

    #[cfg(feature = "message-codec")]
    crate::message_codec::default_encode_decode!(
        PreflightRequestMessage,
        PreflightResponseMessage,
        StartMessage,
        ErrorMessage,
        EndMessage,
        CommandAckMessage,
        ProposeRunCompletionMessage,
        ProposeRunCompletionAckMessage,
        GetStateEphemeralCommandMessage,
        GetStateEphemeralNotificationMessage,
        CallCommandMessage,
        OneWayCallCommandMessage,
        AwaitingOnMessage,
        AttachInvocationCommandMessage,
        GetInvocationOutputCommandMessage
    );

    mod pb_conversion {
        use restate_types::{
            errors::ConversionError,
            journal_v2::{CombinatorType, NotificationId, SignalId, UnresolvedFuture},
        };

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

        impl super::Future {
            // Checks whether the nesting depth of this future stays within
            // `max_depth`, returning `true` as soon as the bound is exceeded.
            //
            // The traversal is iterative rather than recursive to avoid a
            // possible stack overflow on deeply nested futures. It trades that
            // for some heap allocation: an explicit stack pre-sized to
            // `max_depth`.
            pub fn is_too_deep(&self, max_depth: usize) -> bool {
                let mut stack = Vec::with_capacity(max_depth.min(128));
                stack.push(DepthStackFrame {
                    inner: self,
                    cursor: 0,
                });

                let mut depth = 0;
                while let Some(mut current) = stack.pop() {
                    depth = depth.max(stack.len());
                    if depth > max_depth {
                        return true;
                    }

                    if current.cursor >= current.inner.nested_futures.len() {
                        continue;
                    }

                    let child = &current.inner.nested_futures[current.cursor];
                    current.cursor += 1;
                    stack.push(current);
                    stack.push(DepthStackFrame {
                        inner: child,
                        cursor: 0,
                    });
                }

                false
            }
        }

        pub struct MaxDepthReached;
        struct DepthStackFrame<'a> {
            inner: &'a super::Future,
            cursor: usize,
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
    }

    #[cfg(test)]
    mod test {

        #[test]
        fn future_depth() {
            // Fut([])
            let fut = super::Future {
                ..Default::default()
            };

            assert!(!fut.is_too_deep(0));

            // Fut([Fut, Fut]) --> max depth is 1
            let fut = super::Future {
                nested_futures: vec![
                    super::Future {
                        ..Default::default()
                    },
                    super::Future {
                        ..Default::default()
                    },
                ],
                ..Default::default()
            };

            assert!(!fut.is_too_deep(1));
            assert!(fut.is_too_deep(0));

            // Fut([Fut([Fut]), Fut]) --> max depth is 2
            let fut = super::Future {
                nested_futures: vec![
                    super::Future {
                        nested_futures: vec![super::Future {
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    super::Future {
                        ..Default::default()
                    },
                ],
                ..Default::default()
            };

            assert!(!fut.is_too_deep(2));
            assert!(!fut.is_too_deep(3));
            assert!(fut.is_too_deep(1));

            let mut fut = super::Future {
                ..Default::default()
            };

            for _ in 0..10 {
                fut = super::Future {
                    nested_futures: vec![fut],
                    ..Default::default()
                };
            }

            assert!(!fut.is_too_deep(10));
            assert!(fut.is_too_deep(9));
        }
    }
}

/// Preflight messages exchanged between the invoker and the relay at the beginning of a
/// preflight-mode stream (see `service-protocol/dev/restate/service/preflight.proto`).
#[allow(clippy::enum_variant_names)]
pub mod preflight {
    include!(concat!(
        env!("OUT_DIR"),
        "/dev.restate.service.preflight.rs"
    ));
}

// include definitions of deprecated messages that
// are no long in use by latest protocol version but
// kept for backward compatibility
#[allow(dead_code)]
mod legacy {
    include!(concat!(env!("OUT_DIR"), "/dev.restate.service.legacy.rs"));
}

/// Shadow types matching a subset of the wire format of the full `proto`
/// messages, used for partial deserialization on the validation hot path.
/// Each type only declares the field tags relevant to validation; prost
/// silently skips the remaining wire bytes during decoding.
///
/// # Important
/// These messages need to be kept in sync with the protobuf messages from
/// [`super::proto`]. Whenever the service protocol messages change, check
/// these shadow types.
pub mod proto_lite {
    /// Shadow of [`super::proto::AttachInvocationCommandMessage`] that only
    /// decodes the `target` oneof.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct AttachInvocationCommandMessageLite {
        #[prost(oneof = "TargetLite", tags = "1, 3, 4")]
        pub target: Option<TargetLite>,
        /// Relay extension, see [`super::proto::AttachInvocationCommandMessage::relay_effective_scope`].
        #[prost(string, optional, tag = "1001")]
        pub relay_effective_scope: Option<String>,
    }

    /// Shadow of [`super::proto::get_invocation_output_command_message::Target`] and
    /// [`super::proto::attach_invocation_command_message::Target`] that only decodes the target
    /// parts that need validation.
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum TargetLite {
        #[prost(string, tag = "1")]
        InvocationId(String),
        #[prost(message, tag = "3")]
        IdempotentRequestTarget(IdempotentRequestTargetScopeLite),
        #[prost(message, tag = "4")]
        WorkflowTarget(WorkflowTargetScopeLite),
    }

    /// Shadow of [`super::proto::GetInvocationOutputCommandMessage`] that only
    /// decodes the `target` oneof.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct GetInvocationOutputCommandMessageLite {
        #[prost(oneof = "TargetLite", tags = "1, 3, 4")]
        pub target: Option<TargetLite>,
        /// Relay extension, see [`super::proto::GetInvocationOutputCommandMessage::relay_effective_scope`].
        #[prost(string, optional, tag = "1001")]
        pub relay_effective_scope: Option<String>,
    }

    /// Shadow of [`super::proto::WorkflowTarget`]. Only the `scope` field is
    /// decoded since it is the only field validated at the invoker boundary.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct WorkflowTargetScopeLite {
        #[prost(string, optional, tag = "3")]
        pub scope: Option<String>,
    }

    /// Shadow of [`super::proto::IdempotentRequestTarget`]. Only the `scope`
    /// field is decoded since it is the only field validated at the invoker
    /// boundary.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct IdempotentRequestTargetScopeLite {
        #[prost(string, optional, tag = "5")]
        pub scope: Option<String>,
    }

    #[cfg(test)]
    mod tests {
        use prost::Message as _;

        use super::{
            AttachInvocationCommandMessageLite, GetInvocationOutputCommandMessageLite, TargetLite,
        };
        use crate::proto::{
            AttachInvocationCommandMessage, GetInvocationOutputCommandMessage,
            IdempotentRequestTarget, WorkflowTarget, attach_invocation_command_message,
            get_invocation_output_command_message,
        };

        #[test]
        fn attach_invocation_lite_decodes_invocation_id() {
            let full = AttachInvocationCommandMessage {
                target: Some(attach_invocation_command_message::Target::InvocationId(
                    "inv_test".into(),
                )),
                result_completion_id: 42,
                name: "ignored".into(),
                relay_effective_scope: None,
            };

            let bytes = full.encode_to_vec();
            let lite = AttachInvocationCommandMessageLite::decode(bytes.as_slice()).unwrap();

            assert_eq!(
                lite.target,
                Some(TargetLite::InvocationId("inv_test".into()))
            );
        }

        #[test]
        fn attach_invocation_lite_decodes_idempotent_request_scope() {
            let full = AttachInvocationCommandMessage {
                target: Some(
                    attach_invocation_command_message::Target::IdempotentRequestTarget(
                        IdempotentRequestTarget {
                            service_name: "svc".into(),
                            service_key: Some("key".into()),
                            handler_name: "handler".into(),
                            idempotency_key: "idem".into(),
                            scope: Some("scope-1".into()),
                        },
                    ),
                ),
                result_completion_id: 7,
                name: "ignored".into(),
                relay_effective_scope: None,
            };

            let bytes = full.encode_to_vec();
            let lite = AttachInvocationCommandMessageLite::decode(bytes.as_slice()).unwrap();

            match lite.target {
                Some(TargetLite::IdempotentRequestTarget(inner)) => {
                    assert_eq!(inner.scope.as_deref(), Some("scope-1"))
                }
                other => panic!("unexpected target: {other:?}"),
            }
        }

        #[test]
        fn get_invocation_output_lite_decodes_workflow_target_scope() {
            let full = GetInvocationOutputCommandMessage {
                target: Some(
                    get_invocation_output_command_message::Target::WorkflowTarget(WorkflowTarget {
                        workflow_name: "wf".into(),
                        workflow_key: "key".into(),
                        scope: Some("scope-2".into()),
                    }),
                ),
                result_completion_id: 11,
                name: "ignored".into(),
                relay_effective_scope: None,
            };

            let bytes = full.encode_to_vec();
            let lite = GetInvocationOutputCommandMessageLite::decode(bytes.as_slice()).unwrap();

            match lite.target {
                Some(TargetLite::WorkflowTarget(inner)) => {
                    assert_eq!(inner.scope.as_deref(), Some("scope-2"))
                }
                other => panic!("unexpected target: {other:?}"),
            }
        }

        #[test]
        fn get_invocation_output_lite_decodes_workflow_target_without_scope() {
            let full = GetInvocationOutputCommandMessage {
                target: Some(
                    get_invocation_output_command_message::Target::WorkflowTarget(WorkflowTarget {
                        workflow_name: "wf".into(),
                        workflow_key: "key".into(),
                        scope: None,
                    }),
                ),
                result_completion_id: 11,
                name: "ignored".into(),
                relay_effective_scope: None,
            };

            let bytes = full.encode_to_vec();
            let lite = GetInvocationOutputCommandMessageLite::decode(bytes.as_slice()).unwrap();

            match lite.target {
                Some(TargetLite::WorkflowTarget(inner)) => {
                    assert_eq!(inner.scope, None)
                }
                other => panic!("unexpected target: {other:?}"),
            }
        }
    }
}

#[cfg(feature = "message-codec")]
mod dto {
    use prost::Message;
    use restate_types::service_protocol::ServiceProtocolVersion;

    use crate::{
        message_codec::{ServiceWireDecoder, ServiceWireEncoder},
        proto::{CombinatorType, Future, SuspensionMessage},
    };

    impl SuspensionMessage {
        fn flatten_future(
            fut: &Future,
            completions: &mut Vec<u32>,
            signals: &mut Vec<u32>,
            named_signals: &mut Vec<String>,
        ) {
            completions.extend_from_slice(&fut.waiting_completions);
            signals.extend_from_slice(&fut.waiting_signals);
            named_signals.extend_from_slice(&fut.waiting_named_signals);

            for sub in &fut.nested_futures {
                Self::flatten_future(sub, completions, signals, named_signals);
            }
        }

        /// Flattens all completions, signals and named signals
        /// for compatibility with suspension message v6
        fn flatten(&self) -> (Vec<u32>, Vec<u32>, Vec<String>) {
            let mut completions = vec![];
            let mut signals = vec![];
            let mut named_signals = vec![];

            if let Some(fut) = &self.awaiting_on {
                Self::flatten_future(fut, &mut completions, &mut signals, &mut named_signals);
            }

            (completions, signals, named_signals)
        }

        fn as_suspension_v6(&self) -> SuspensionMessageV6 {
            let (waiting_completions, waiting_signals, waiting_named_signals) = self.flatten();

            SuspensionMessageV6 {
                waiting_completions,
                waiting_signals,
                waiting_named_signals,
            }
        }
    }

    use crate::legacy::SuspensionMessageV6;

    impl From<SuspensionMessageV6> for SuspensionMessage {
        fn from(value: SuspensionMessageV6) -> Self {
            let fut = Future {
                combinator_type: CombinatorType::Unknown.into(),
                waiting_completions: value.waiting_completions,
                waiting_signals: value.waiting_signals,
                waiting_named_signals: value.waiting_named_signals,
                nested_futures: Vec::default(),
            };

            Self {
                awaiting_on: Some(fut),
            }
        }
    }

    /// The ServiceWireEncoder is only for completion since
    /// it's required by the wire Message types. In reality
    /// there is no scenario where we actually do SuspensionMessage::encode
    impl ServiceWireEncoder for SuspensionMessage {
        fn encode(
            &self,
            buf: &mut impl bytes::BufMut,
            service_protocol_version: ServiceProtocolVersion,
        ) -> Result<(), crate::message_codec::MessageEncodingError> {
            assert_ne!(
                service_protocol_version,
                ServiceProtocolVersion::Unspecified
            );

            match service_protocol_version {
                ServiceProtocolVersion::Unspecified => {
                    unreachable!("unspecified service protocol version should never be selected");
                }
                ServiceProtocolVersion::V1
                | ServiceProtocolVersion::V2
                | ServiceProtocolVersion::V3
                | ServiceProtocolVersion::V4
                | ServiceProtocolVersion::V5
                | ServiceProtocolVersion::V6 => {
                    let suspension_v6 = self.as_suspension_v6();
                    prost::Message::encode(&suspension_v6, buf)?;
                }
                ServiceProtocolVersion::V7 | ServiceProtocolVersion::V8 => {
                    prost::Message::encode(self, buf)?
                }
            };

            Ok(())
        }

        fn encoded_len(
            &self,
            service_protocol_version: restate_types::service_protocol::ServiceProtocolVersion,
        ) -> usize {
            assert_ne!(
                service_protocol_version,
                ServiceProtocolVersion::Unspecified
            );

            match service_protocol_version {
                ServiceProtocolVersion::Unspecified => {
                    unreachable!("unspecified service protocol version should never be selected");
                }
                ServiceProtocolVersion::V1
                | ServiceProtocolVersion::V2
                | ServiceProtocolVersion::V3
                | ServiceProtocolVersion::V4
                | ServiceProtocolVersion::V5
                | ServiceProtocolVersion::V6 => {
                    let suspension_v6 = self.as_suspension_v6();
                    prost::Message::encoded_len(&suspension_v6)
                }
                ServiceProtocolVersion::V7 | ServiceProtocolVersion::V8 => {
                    prost::Message::encoded_len(self)
                }
            }
        }
    }

    impl ServiceWireDecoder for SuspensionMessage {
        fn decode(
            buf: impl bytes::Buf,
            service_protocol_version: restate_types::service_protocol::ServiceProtocolVersion,
        ) -> Result<Self, crate::message_codec::MessageEncodingError> {
            assert_ne!(
                service_protocol_version,
                ServiceProtocolVersion::Unspecified
            );

            let msg = match service_protocol_version {
                ServiceProtocolVersion::Unspecified => {
                    unreachable!("unspecified service protocol version should never be selected");
                }
                ServiceProtocolVersion::V1
                | ServiceProtocolVersion::V2
                | ServiceProtocolVersion::V3
                | ServiceProtocolVersion::V4
                | ServiceProtocolVersion::V5
                | ServiceProtocolVersion::V6 => SuspensionMessageV6::decode(buf)?.into(),
                ServiceProtocolVersion::V7 | ServiceProtocolVersion::V8 => {
                    <SuspensionMessage as prost::Message>::decode(buf)?
                }
            };

            Ok(msg)
        }
    }
}
