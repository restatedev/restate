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

    #[cfg(feature = "message-codec")]
    crate::message_codec::default_encode_decode!(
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
        use restate_types::invocation::DeploymentAffinityPolicy;

        impl super::DeploymentAffinity {
            pub fn into_policy(self) -> Option<DeploymentAffinityPolicy> {
                match self {
                    Self::None => None,
                    Self::Preferred => Some(DeploymentAffinityPolicy::Preferred),
                    Self::Required => Some(DeploymentAffinityPolicy::Required),
                }
            }

            pub fn from_policy(policy: Option<DeploymentAffinityPolicy>) -> Self {
                match policy {
                    None => Self::None,
                    Some(DeploymentAffinityPolicy::Preferred) => Self::Preferred,
                    Some(DeploymentAffinityPolicy::Required) => Self::Required,
                }
            }
        }
    }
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
    use restate_types::journal_v2::{CombinatorType, FutureMessage};
    use restate_types::service_protocol::ServiceProtocolVersion;

    use crate::{
        message_codec::{ServiceWireDecoder, ServiceWireEncoder},
        proto::SuspensionMessage,
    };

    impl SuspensionMessage {
        fn flatten_future(
            fut: &FutureMessage,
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
            let fut = FutureMessage {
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
                ServiceProtocolVersion::V7
                | ServiceProtocolVersion::V8
                | ServiceProtocolVersion::V9 => prost::Message::encode(self, buf)?,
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
                ServiceProtocolVersion::V7
                | ServiceProtocolVersion::V8
                | ServiceProtocolVersion::V9 => prost::Message::encoded_len(self),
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
                ServiceProtocolVersion::V7
                | ServiceProtocolVersion::V8
                | ServiceProtocolVersion::V9 => <SuspensionMessage as prost::Message>::decode(buf)?,
            };

            Ok(msg)
        }
    }
}
