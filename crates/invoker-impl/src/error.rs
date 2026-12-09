// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error as StdError;
use std::fmt;
use std::ops::RangeInclusive;
use std::time::Duration;

use http::{HeaderName, HeaderValue};

use restate_memory::OutOfMemoryKind;
use restate_service_client::ServiceClientError;
use restate_service_protocol_v4::message_codec::EncodingError;
use restate_types::errors::{IdDecodeError, InvocationError, InvocationErrorCode, codes};
use restate_types::identifiers::DeploymentId;
use restate_types::journal::raw::RawEntryCodecError;
use restate_types::journal::{EntryIndex, EntryType};
use restate_types::journal_events::TransientErrorEvent;
use restate_types::journal_v2;
use restate_types::journal_v2::CommandIndex;
use restate_types::service_protocol::{
    MAX_INFLIGHT_SERVICE_PROTOCOL_VERSION, MIN_INFLIGHT_SERVICE_PROTOCOL_VERSION, ProtocolFamily,
    ServiceProtocolVersion,
};
use restate_util_bytecount::NonZeroByteCount;
use restate_util_string::RestrictedValueError;
use restate_util_time::FriendlyDuration;
use restate_worker_api::invoker::{InvocationErrorReport, InvocationReaderError};

#[derive(Debug, thiserror::Error, codederror::CodedError)]
pub(crate) enum InvokerError {
    #[error("no deployment was found to process the invocation")]
    #[code(restate_errors::RT0011)]
    NoDeploymentForService,
    #[error(
        "the invocation has a deployment id associated, but it was not found in the registry. This might indicate that a deployment was forcefully removed from the registry, but there are still in-flight invocations pinned to it"
    )]
    #[code(restate_errors::RT0011)]
    UnknownDeployment(DeploymentId),

    #[error("unexpected http status code: {0}")]
    #[code(restate_errors::RT0012)]
    UnexpectedResponse(http::StatusCode),
    #[error("cannot start the invocation because the SDK doesn't support the protocol version '{}' negotiated at discovery time", .0.as_repr())]
    #[code(restate_errors::RT0015)]
    BadNegotiatedServiceProtocolVersion(ServiceProtocolVersion),
    #[error("service replied with content too large")]
    #[code(restate_errors::RT0019)]
    ContentTooLarge,

    #[error("unexpected content type '{0:?}'; expected content type '{1:?}'")]
    #[code(restate_errors::RT0012)]
    UnexpectedContentType(Option<HeaderValue>, HeaderValue),
    #[error("received unexpected message: {0:?}")]
    #[code(restate_errors::RT0012)]
    UnexpectedMessageV4(restate_service_protocol_v4::message_codec::MessageType),
    #[error("message encoding error: {0}")]
    #[code(restate_errors::RT0012)]
    Encoding(#[from] journal_v2::encoding::DecodingError),
    #[error("message encoding error: {0}")]
    Encoder(
        #[from]
        #[code]
        EncodingError,
    ),
    #[error("cannot decode entry: {0}")]
    #[code(restate_errors::RT0012)]
    RawEntry(#[from] RawEntryCodecError),
    #[error("cannot decode entry: {0}")]
    #[code(restate_errors::RT0012)]
    RawEntryV2(#[from] journal_v2::raw::RawEntryError),
    #[error(
        "Unexpected end of invocation stream, after EndMessage or ErrorMessage or SuspensionMessage no other bytes should be received"
    )]
    #[code(restate_errors::RT0012)]
    WriteAfterEndOfStream,
    #[error("Cannot decode header '{0}': {1}")]
    #[code(restate_errors::RT0012)]
    BadHeader(HeaderName, #[source] http::header::ToStrError),
    #[error("got empty SuspensionMessage")]
    #[code(restate_errors::RT0012)]
    EmptySuspensionMessage,
    #[error("got empty AwaitingOnMessage")]
    #[code(restate_errors::RT0012)]
    EmptyAwaitingOnMessage,
    #[error("malformed ProposeRunCompletionMessage, missing result field")]
    #[code(restate_errors::RT0012)]
    MalformedProposeRunCompletion,
    #[error("malformed GetStateEphemeralCommandMessage, the key is not a valid UTF-8 string: {0}")]
    #[code(restate_errors::RT0012)]
    MalformedGetStateEphemeralCommand(#[source] std::str::Utf8Error),
    #[error(
        "cannot process GetStateEphemeralCommandMessage, this service type doesn't have state access"
    )]
    #[code(restate_errors::RT0012)]
    GetStateEphemeralCommandWithoutStateAccess,

    #[error("error when trying to read the journal: {0}")]
    #[code(restate_errors::RT0006)]
    JournalReader(anyhow::Error),
    #[error("error when trying to read the journal: not invoked")]
    #[code(unknown)]
    NotInvoked,
    #[error("error when trying to read the service instance state: {0}")]
    #[code(restate_errors::RT0006)]
    StateReader(anyhow::Error),
    #[error(
        "error when reading the journal: expected to read {expected} entries, but read only {actual}. This indicates a bug or a storage corruption."
    )]
    #[code(unknown)]
    UnexpectedEntryCount { actual: u32, expected: u32 },
    #[error(transparent)]
    #[code(restate_errors::RT0010)]
    Client(Box<ServiceClientError>),
    #[error("unexpected error while reading the response body: {0}")]
    #[code(restate_errors::RT0010)]
    ClientBody(Box<dyn std::error::Error + Send + Sync>),
    #[error("unexpected closed request stream while trying to write a message")]
    #[code(restate_errors::RT0010)]
    UnexpectedClosedRequestStream,

    #[error("the invocation stream was closed after the 'abort timeout' ({0}) fired.")]
    #[code(restate_errors::RT0001)]
    AbortTimeoutFired(FriendlyDuration),

    #[error(
        "sending the invocation's state and journal to the service deployment did not complete within {0}. The deployment might not be reading the request body."
    )]
    #[code(restate_errors::RT0010)]
    ReplayTimeoutFired(FriendlyDuration),

    #[error("cannot process command {1} (command index {0}) because of a failed precondition: {2}")]
    CommandPrecondition(
        CommandIndex,
        journal_v2::EntryType,
        #[source]
        #[code]
        CommandPreconditionError,
    ),

    #[error(transparent)]
    Sdk(
        #[from]
        #[code]
        SdkInvocationError,
    ),
    #[error(transparent)]
    SdkV2(
        #[from]
        #[code]
        SdkInvocationErrorV2,
    ),

    #[error("cannot talk to service endpoint '{0}' because its service protocol versions [{start}, {end}] are incompatible with the server's service protocol versions [{min}, {max}].", start = .1.start(), end = .1.end(), min = i32::from(MIN_INFLIGHT_SERVICE_PROTOCOL_VERSION), max = i32::from(MAX_INFLIGHT_SERVICE_PROTOCOL_VERSION))]
    #[code(restate_errors::RT0013)]
    IncompatibleServiceEndpoint(DeploymentId, RangeInclusive<i32>),
    #[error("cannot resume invocation because it was created with an incompatible service protocol version '{}' and the server does not support upgrading versions yet", .0.as_repr())]
    #[code(restate_errors::RT0014)]
    ResumeWithWrongServiceProtocolVersion(ServiceProtocolVersion),

    #[error("service is temporary unavailable '{0}'")]
    #[code(restate_errors::RT0010)]
    ServiceUnavailable(http::StatusCode),

    #[error(
        "service is rate limited due to '{code}'{}",
        retry_after_display(retry_after)
    )]
    #[code(restate_errors::RT0023)]
    RateLimited {
        code: http::StatusCode,
        retry_after: Option<Duration>,
    },
    #[error(
        "service {0} is exposed by the deprecated deployment {1}, please upgrade the SDK used by the service."
    )]
    #[code(restate_errors::RT0020)]
    DeploymentDeprecated(String, DeploymentId),

    #[error("{0}")]
    #[code(restate_errors::RT0001)]
    OutOfMemory(InvocationMemoryExhausted),
    #[error("maximum awaited future depth limit of {limit} has been reached.")]
    #[code(restate_errors::RT0025)]
    MaxFutureDepthReached { limit: usize },
    #[error("explicit recovery protocol violation: {0}")]
    #[code(unknown)]
    ErProtocolViolation(String),
    #[error("cannot decode an explicit recovery protocol message: {0}")]
    #[code(unknown)]
    ErDecode(#[from] restate_service_protocol_explicit_recovery::codec::DecodeError),
    #[error(
        "the deployment {0} does not speak a version of the explicit recovery protocol this server speaks (declared: {1:?})"
    )]
    #[code(unknown)]
    ErNoCommonVersion(DeploymentId, Option<RangeInclusive<i32>>),
    #[error(
        "the deployment {0} cannot run the explicit recovery protocol: it needs HTTP/2 with protocol mode BIDI_STREAM"
    )]
    #[code(unknown)]
    ErNeedsHttp2Bidi(DeploymentId),
    #[error("the input of the invocation was not found")]
    #[code(unknown)]
    ErMissingInput,
    #[error("the signal '{name}' with index {index} was not found")]
    #[code(unknown)]
    ErMissingSignal { name: String, index: u32 },
    #[error(
        "a query of a session object only reads its state, but the SDK sent {0}: the query is refused"
    )]
    #[code(unknown)]
    ErQueryRefused(&'static str),
    #[error(
        "the handler was shut down for inactivity and did not send its last message within {0:?}"
    )]
    #[code(unknown)]
    ErShutdownNotAnswered(Duration),
    #[error(
        "the handler {service}/{handler} is on the {expected:?} protocol family, but the invocation was created for the {actual:?} family. The family of an invocation is fixed at creation"
    )]
    #[code(unknown)]
    WrongProtocolFamily {
        service: String,
        handler: String,
        expected: ProtocolFamily,
        actual: ProtocolFamily,
    },
}

/// Describes a memory budget exhaustion that occurred during invocation
/// processing. Carried through the invoker pipeline from the origin site
/// (journal reader, state reader) all the way to the invoker main loop
/// where it either triggers a yield or an error effect.
#[derive(Debug, Clone)]
pub(crate) struct InvocationMemoryExhausted {
    /// Bytes needed to satisfy the failed allocation.
    pub needed: NonZeroByteCount,
    /// Why the allocation failed.
    pub kind: OutOfMemoryKind,
    /// Human-readable description of what was being done when the OOM occurred.
    pub context: &'static str,
}

impl fmt::Display for InvocationMemoryExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hint = match self.kind {
            OutOfMemoryKind::PoolExhausted => "consider increasing 'worker.invoker.memory-limit'",
            OutOfMemoryKind::UpperBoundExceeded => {
                "consider increasing 'worker.invoker.per-invocation-memory-limit'"
            }
        };
        write!(
            f,
            "memory budget exhausted ({}) while {}: needed {}; {}",
            self.kind, self.context, self.needed, hint,
        )
    }
}

fn retry_after_display(after: &Option<Duration>) -> String {
    match after {
        Some(duration) => format!(" (got retry-after header: {} seconds)", duration.as_secs()),
        None => String::new(),
    }
}

impl InvokerError {
    pub(crate) fn error_stacktrace(&self) -> Option<&str> {
        match self {
            InvokerError::Sdk(s) => s.error.stacktrace().filter(|&s| !s.is_empty()),
            InvokerError::SdkV2(s) => s.error.stacktrace().filter(|&s| !s.is_empty()),
            _ => None,
        }
    }

    pub(crate) fn is_transient(&self) -> bool {
        match self {
            InvokerError::NotInvoked => false,
            InvokerError::OutOfMemory(oom) => oom.kind != OutOfMemoryKind::UpperBoundExceeded,
            // The service sends the same message again on retry.
            InvokerError::Encoder(EncodingError::MessageSizeLimit(..)) => false,
            _ => true,
        }
    }

    pub(crate) fn should_bump_start_message_retry_count_since_last_stored_entry(&self) -> bool {
        !matches!(
            self,
            InvokerError::NotInvoked
                | InvokerError::JournalReader(_)
                | InvokerError::StateReader(_)
                | InvokerError::NoDeploymentForService
                | InvokerError::BadNegotiatedServiceProtocolVersion(_)
                | InvokerError::UnknownDeployment(_)
                | InvokerError::ResumeWithWrongServiceProtocolVersion(_)
                | InvokerError::IncompatibleServiceEndpoint(_, _)
                | InvokerError::OutOfMemory(_)
        )
    }

    /// Converts a journal reader error, preserving budget exhaustion as
    /// [`InvokerError::OutOfMemory`].
    pub(crate) fn from_journal_reader<E: InvocationReaderError>(e: E) -> Self {
        if let Some(oom) = e.budget_exhaustion() {
            InvokerError::OutOfMemory(InvocationMemoryExhausted {
                needed: oom.needed,
                kind: oom.kind,
                context: "reading journal entries",
            })
        } else {
            InvokerError::JournalReader(e.into())
        }
    }

    /// Converts a state reader error, preserving budget exhaustion as
    /// [`InvokerError::OutOfMemory`].
    pub(crate) fn from_state_reader<E: InvocationReaderError>(e: E) -> Self {
        if let Some(oom) = e.budget_exhaustion() {
            InvokerError::OutOfMemory(InvocationMemoryExhausted {
                needed: oom.needed,
                kind: oom.kind,
                context: "reading service state",
            })
        } else {
            InvokerError::StateReader(e.into())
        }
    }

    pub(crate) fn requested_error_behavior(&self) -> RequestedErrorBehavior {
        match self {
            InvokerError::SdkV2(SdkInvocationErrorV2 {
                requested_error_behavior,
                ..
            }) => *requested_error_behavior,
            InvokerError::Sdk(SdkInvocationError {
                next_retry_interval_override,
                ..
            }) => RequestedErrorBehavior::retry(*next_retry_interval_override),
            InvokerError::RateLimited { retry_after, .. } => {
                RequestedErrorBehavior::retry(*retry_after)
            }
            InvokerError::MaxFutureDepthReached { .. } => RequestedErrorBehavior::Pause,
            InvokerError::DeploymentDeprecated { .. } => RequestedErrorBehavior::Fail,
            _ => RequestedErrorBehavior::Retry,
        }
    }

    pub(crate) fn into_invocation_error(self) -> InvocationError {
        match self {
            InvokerError::Sdk(sdk_error) => *sdk_error.error,
            InvokerError::SdkV2(sdk_error) => *sdk_error.error,
            e @ InvokerError::BadNegotiatedServiceProtocolVersion(_) => {
                InvocationError::new(codes::UNSUPPORTED_MEDIA_TYPE, e.to_string())
            }
            e => InvocationError::internal(e.to_string()),
        }
    }

    pub(crate) fn into_invocation_error_report(mut self) -> InvocationErrorReport {
        let doc_error_code = codederror::CodedError::code(&self);
        let maybe_related_entry = match self {
            InvokerError::Sdk(SdkInvocationError {
                ref mut related_entry,
                ..
            }) => related_entry.take(),
            InvokerError::SdkV2(SdkInvocationErrorV2 {
                related_command: ref mut related_entry,
                ..
            }) => related_entry
                .take()
                .map(InvocationErrorRelatedCommandV2::best_effort_into_v1),
            _ => None,
        }
        .unwrap_or_default();
        let err = self.into_invocation_error();

        InvocationErrorReport {
            doc_error_code,
            err,
            related_entry_index: maybe_related_entry.related_entry_index,
            related_entry_name: maybe_related_entry.related_entry_name,
            related_entry_type: maybe_related_entry.related_entry_type,
        }
    }

    /// The journal event of an attempt that failed with this error.
    pub(crate) fn into_transient_error_event(self) -> TransientErrorEvent {
        let related_command_type = match &self {
            InvokerError::SdkV2(SdkInvocationErrorV2 {
                related_command: Some(related_command),
                ..
            }) => related_command
                .related_entry_type
                .and_then(|e| e.try_as_command_ref().copied()),
            _ => None,
        };
        let report = self.into_invocation_error_report();
        TransientErrorEvent {
            error_code: report.err.code(),
            error_message: report.err.message().to_owned(),
            error_stacktrace: report.err.stacktrace().map(|s| s.to_owned()),
            restate_doc_error_code: report.doc_error_code.map(|c| c.code().to_owned()),
            related_command_index: report.related_entry_index,
            related_command_name: report.related_entry_name,
            related_command_type,
        }
    }
}

#[derive(Debug, thiserror::Error, codederror::CodedError)]
#[code(restate_errors::RT0017)]
pub(crate) enum CommandPreconditionError {
    #[error("the service handler {0}/{1} was not found")]
    #[code(restate_errors::RT0018)]
    ServiceHandlerNotFound(String, String),
    #[error("the request key is not a valid UTF-8 string: {0}")]
    BadRequestKey(#[from] std::str::Utf8Error),
    #[error(
        "a key was provided, but the callee '{0}' is a Service. Only VirtualObjects or Workflows accept a key"
    )]
    UnexpectedKey(String),
    #[error("the idempotency key provided in the request is empty")]
    EmptyIdempotencyKey,
    #[error("unsupported entry type, only Workflow services support it")]
    NoWorkflowOperations,
    #[error("unsupported entry type, this service type doesn't have state access")]
    NoStateOperations,
    #[error("unsupported entry type, this handler type cannot write state")]
    NoWriteStateOperations,
    #[error("the service {0} is exposed by the deprecated deployment {1}.")]
    #[code(restate_errors::RT0020)]
    DeploymentDeprecated(String, DeploymentId),
    #[error(
        "limit key was provided without a scope. Limit keys take effect only when used in combination with scope"
    )]
    #[code(restate_errors::RT0024)]
    LimitKeyWithoutScope,
    #[error("the provided scope '{0}' is invalid: {1}")]
    #[code(restate_errors::RT0024)]
    InvalidScope(String, RestrictedValueError),
    #[error("the provided limit key '{0}' is invalid: {1}")]
    #[code(restate_errors::RT0024)]
    InvalidLimitKey(String, restate_types::limit_key::ParseError),
    #[error("invalid invocation id {0}: {1}")]
    InvalidInvocationId(String, IdDecodeError),
}

#[derive(Debug)]
pub(crate) struct SdkInvocationError {
    pub(crate) related_entry: Option<InvocationErrorRelatedEntry>,
    pub(crate) next_retry_interval_override: Option<Duration>,
    pub(crate) error: Box<InvocationError>,
}

impl fmt::Display for SdkInvocationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.error.code() == codes::JOURNAL_MISMATCH {
            writeln!(
                f,
                "Detected journal mismatch. Either some code within the handler is non-deterministic, or the code was updated without registering a new service deployment."
            )?;
        } else {
            writeln!(
                f,
                "Got a (transient) error from the service while processing invocation."
            )?;
        }

        // We don't use the default formatting of error, as we want to display the stacktrace at the bottom
        writeln!(f, "[{}] {}.", self.error.code(), self.error.message())?;

        if let Some(related_entry) = &self.related_entry {
            if related_entry.entry_was_committed {
                write!(f, "> This error originated after executing {related_entry}")?;
            } else {
                write!(
                    f,
                    "> This error originated while processing {related_entry}"
                )?;
            }
        }
        Ok(())
    }
}

impl StdError for SdkInvocationError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.error)
    }

    fn cause(&self) -> Option<&dyn StdError> {
        Some(&self.error)
    }
}

impl codederror::CodedError for SdkInvocationError {
    fn code(&self) -> Option<&'static codederror::Code> {
        Some(specialized_restate_error_code_for_invocation_error(
            self.error.code(),
        ))
    }
}

#[derive(Debug, Default)]
pub(crate) struct InvocationErrorRelatedEntry {
    pub(crate) related_entry_index: Option<EntryIndex>,
    pub(crate) related_entry_name: Option<String>,
    pub(crate) related_entry_type: Option<EntryType>,
    pub(crate) entry_was_committed: bool,
}

impl fmt::Display for InvocationErrorRelatedEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(t) = self.related_entry_type {
            write!(f, "{t}")?;
        } else {
            write!(f, "Unknown")?;
        }
        if let Some(n) = &self.related_entry_name
            && !n.is_empty()
        {
            write!(f, "(\"{n}\")")?;
        }
        if let Some(i) = self.related_entry_index {
            write!(f, "[index {i}]")?;
        }
        Ok(())
    }
}

/// What the SDK requested the invoker to do when an invocation fails.
///
/// Mirrors the protocol's `ErrorBehavior`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum RequestedErrorBehavior {
    /// Retry the invocation using the configured retry policy.
    #[default]
    Retry,
    /// Retry the invocation after the given delay, overriding the retry policy
    /// for the next retry attempt only.
    RetryWithIntervalOverride(Duration),
    /// Pause the invocation instead of retrying.
    Pause,
    /// Fail the invocation, without retrying.
    Fail,
}

impl RequestedErrorBehavior {
    /// Build a retry behavior, optionally overriding the retry interval for the next attempt.
    pub(crate) fn retry(next_retry_interval_override: Option<Duration>) -> Self {
        match next_retry_interval_override {
            Some(interval) => Self::RetryWithIntervalOverride(interval),
            None => Self::Retry,
        }
    }
}

#[derive(Debug)]
pub(crate) struct SdkInvocationErrorV2 {
    pub(crate) related_command: Option<InvocationErrorRelatedCommandV2>,
    pub(crate) error: Box<InvocationError>,
    pub(crate) requested_error_behavior: RequestedErrorBehavior,
}

impl SdkInvocationErrorV2 {
    pub(crate) fn unknown() -> Self {
        Self {
            related_command: None,
            error: Default::default(),
            requested_error_behavior: RequestedErrorBehavior::default(),
        }
    }
}

impl fmt::Display for SdkInvocationErrorV2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.error.code() == codes::JOURNAL_MISMATCH {
            writeln!(
                f,
                "Detected journal mismatch. Either some code within the handler is non-deterministic, or the code was updated without registering a new service deployment."
            )?;
        } else {
            writeln!(
                f,
                "Got a (transient) error from the service while processing invocation."
            )?;
        }

        // We don't use the default formatting of error, as we wanna display the stacktrace at the bottom
        writeln!(f, "[{}] {}.", self.error.code(), self.error.message())?;

        if let Some(related_command) = &self.related_command {
            if related_command.command_was_committed {
                write!(
                    f,
                    "> This error originated after executing {related_command}"
                )?;
            } else {
                write!(
                    f,
                    "> This error originated while processing {related_command}"
                )?;
            }
        }
        Ok(())
    }
}

impl StdError for SdkInvocationErrorV2 {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.error)
    }

    fn cause(&self) -> Option<&dyn StdError> {
        Some(&self.error)
    }
}

impl codederror::CodedError for SdkInvocationErrorV2 {
    fn code(&self) -> Option<&'static codederror::Code> {
        Some(specialized_restate_error_code_for_invocation_error(
            self.error.code(),
        ))
    }
}

#[derive(Debug, Default)]
pub(crate) struct InvocationErrorRelatedCommandV2 {
    pub(crate) related_command_index: Option<EntryIndex>,
    pub(crate) related_command_name: Option<String>,
    pub(crate) related_entry_type: Option<journal_v2::EntryType>,
    pub(crate) command_was_committed: bool,
}

impl InvocationErrorRelatedCommandV2 {
    pub(crate) fn best_effort_into_v1(self) -> InvocationErrorRelatedEntry {
        InvocationErrorRelatedEntry {
            related_entry_index: self.related_command_index,
            related_entry_name: self.related_command_name,
            // Until the invoker status handle doesn't support the v2 types, let's migrate some common entry types to v1
            related_entry_type: match self.related_entry_type {
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::Run)) => {
                    Some(EntryType::Run)
                }
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::Call)) => {
                    Some(EntryType::Call)
                }
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::OneWayCall)) => {
                    Some(EntryType::OneWayCall)
                }
                Some(journal_v2::EntryType::Command(
                    journal_v2::CommandType::CompleteAwakeable,
                )) => Some(EntryType::CompleteAwakeable),
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::SetState)) => {
                    Some(EntryType::SetState)
                }
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyState)) => {
                    Some(EntryType::GetState)
                }
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::GetEagerState)) => {
                    Some(EntryType::GetState)
                }
                Some(journal_v2::EntryType::Command(journal_v2::CommandType::GetLazyStateKeys)) => {
                    Some(EntryType::GetStateKeys)
                }
                Some(journal_v2::EntryType::Command(
                    journal_v2::CommandType::GetEagerStateKeys,
                )) => Some(EntryType::GetStateKeys),
                _ => None,
            },
            entry_was_committed: self.command_was_committed,
        }
    }
}

impl fmt::Display for InvocationErrorRelatedCommandV2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(t) = self.related_entry_type {
            write!(f, "{t}")?;
        } else {
            write!(f, "Unknown")?;
        }
        if let Some(n) = &self.related_command_name
            && !n.is_empty()
        {
            write!(f, "(named \"{n}\")")?;
        }
        if let Some(i) = self.related_command_index {
            write!(f, "[command index {i}]")?;
        }
        Ok(())
    }
}

fn specialized_restate_error_code_for_invocation_error(
    invocation_error_code: InvocationErrorCode,
) -> &'static codederror::Code {
    match invocation_error_code {
        codes::JOURNAL_MISMATCH => &restate_errors::RT0016,
        codes::PROTOCOL_VIOLATION => &restate_errors::RT0012,
        _ => &restate_errors::RT0007,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::*;

    #[test]
    fn size_limit_errors_are_not_transient() {
        let message_size_limit = InvokerError::Encoder(EncodingError::MessageSizeLimit(
            2,
            NonZeroUsize::new(1).unwrap(),
        ));
        assert!(!message_size_limit.is_transient());

        let memory = |kind| {
            InvokerError::OutOfMemory(InvocationMemoryExhausted {
                needed: NonZeroByteCount::new(NonZeroUsize::new(1).unwrap()),
                kind,
                context: "test",
            })
        };
        assert!(!memory(OutOfMemoryKind::UpperBoundExceeded).is_transient());
        assert!(memory(OutOfMemoryKind::PoolExhausted).is_transient());
        assert!(InvokerError::ContentTooLarge.is_transient());
    }
}
