// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;
use std::num::NonZeroU32;

use bytes::Bytes;
use bytestring::ByteString;
use futures::Stream;

use restate_memory::{
    ClaimedMemoryPool, LocalMemoryLease, LocalMemoryPool, OutOfMemory, PinnableMemoryStream,
};
use restate_storage_api::explicit_recovery_table::ErStateOwner;
use restate_types::deployment::PinnedDeployment;
use restate_types::identifiers::{DeploymentId, EntryIndex, InvocationId, ServiceId};
use restate_types::invocation::{Header, ServiceInvocationSpanContext};
use restate_types::journal::CompletionResult;
use restate_types::journal::raw::PlainRawEntry;
use restate_types::journal_v2::SignalResult;
use restate_types::schema::invocation_target::StatePreloadPolicy;
use restate_types::storage::StoredRawEntry;
use restate_types::time::MillisSinceEpoch;

/// Which journal storage table an invocation's entries are stored in.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum JournalKind {
    /// Legacy journal table (service protocol v1-v3).
    V1,
    /// New journal table (service protocol v4+).
    V2,
}

/// Metadata associated with a journal
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct JournalMetadata {
    pub length: EntryIndex,
    pub span_context: ServiceInvocationSpanContext,
    pub pinned_deployment: Option<PinnedDeployment>,
    /// This value is not agreed among Partition processor replicas right now.
    ///
    /// The upper bound for the total clock skew is the clock skew of the different machines
    /// and the max time difference between two replicas applying the journal append command.
    pub last_modification_date: MillisSinceEpoch,
    pub random_seed: u64,
    pub journal_kind: JournalKind,
}

impl JournalMetadata {
    pub fn new(
        length: EntryIndex,
        span_context: ServiceInvocationSpanContext,
        pinned_deployment: Option<PinnedDeployment>,
        last_modification_date: MillisSinceEpoch,
        random_seed: u64,
        journal_kind: JournalKind,
    ) -> Self {
        Self {
            pinned_deployment,
            span_context,
            length,
            last_modification_date,
            random_seed,
            journal_kind,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum JournalEntry {
    JournalV1(PlainRawEntry),
    /// V1 journal entry where only the completion result is stored (completion arrived before entry).
    JournalV1Completion(CompletionResult),
    JournalV2(StoredRawEntry),
}

/// What an attempt of an explicit recovery invocation reads of the status when it starts.
#[derive(Debug, Clone)]
pub struct ErAttemptMetadata {
    /// Number of the attempt the status is at. The attempt checks that it is its own.
    pub attempt: u32,
    /// The deployment pinned by the first attempt, if any.
    pub pinned_deployment_id: Option<DeploymentId>,
    /// The lowest result id the attempt may use.
    pub next_result_id: NonZeroU32,
    /// The invocation received the cancel signal.
    pub cancelled: bool,
    pub span_context: ServiceInvocationSpanContext,
}

/// The headers and the input of an explicit recovery invocation, with the lease for their size.
pub type ErInput = (Vec<Header>, Bytes, LocalMemoryLease);

/// Error trait for invocation reader operations.
///
/// Implementations should indicate when a failure is due to memory budget
/// exhaustion so that callers can yield the invocation instead of treating
/// it as a transient storage error.
pub trait InvocationReaderError: std::error::Error + Send + Sync + 'static {
    /// If this error represents a memory budget exhaustion, returns the
    /// [`OutOfMemory`] describing what was requested and why it failed.
    fn budget_exhaustion(&self) -> Option<OutOfMemory>;
}

impl InvocationReaderError for std::convert::Infallible {
    fn budget_exhaustion(&self) -> Option<OutOfMemory> {
        match *self {}
    }
}

/// Read information about invocations from the underlying storage.
pub trait InvocationReader {
    type Transaction<'a>: InvocationReaderTransaction + Send
    where
        Self: 'a;
    type Error: InvocationReaderError;

    /// Create a read transaction to read information about invocations from the underlying storage.
    fn transaction(&mut self) -> Result<Self::Transaction<'_>, Self::Error>;

    /// Budget-gated point read of a single journal entry.
    ///
    /// Peeks the raw byte size from storage, acquires a [`LocalMemoryLease`]
    /// from `budget` for that size *before* the entry is decoded, then decodes
    /// and returns the entry together with its lease.
    fn read_journal_entry_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        entry_index: EntryIndex,
        journal_kind: JournalKind,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<Option<(JournalEntry, LocalMemoryLease)>, Self::Error>> + Send;

    /// Budget-gated, non-transactional point read of a single state entry.
    ///
    /// Used during the bidi-stream phase to answer ephemeral state reads (service protocol V8+),
    /// which are not recorded in the journal, and the object state reads of the explicit recovery
    /// protocol family. The read reflects the latest committed state.
    ///
    /// A [`LocalMemoryLease`] is acquired from `budget` for the value size *before* copying it.
    fn read_state_entry_budgeted(
        &mut self,
        service_id: &ServiceId,
        key: &ByteString,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<Option<(Bytes, LocalMemoryLease)>, Self::Error>> + Send;

    // -- Explicit recovery protocol family: reads of the latest committed state, made while an
    // attempt runs. Budget-gated like the reads above: a [`LocalMemoryLease`] is acquired from
    // `budget` for the size of what is read *before* it is copied, and returned with it. The
    // object's user state is the object's state: a point read of it is
    // [`Self::read_state_entry_budgeted`]. The other scopes are read by their [`ErStateOwner`].

    /// The keys of the object's user state. One lease for all the keys.
    fn read_er_object_state_keys_budgeted(
        &mut self,
        service_id: &ServiceId,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<(Vec<Bytes>, LocalMemoryLease), Self::Error>> + Send;

    fn read_er_state_entry_budgeted(
        &mut self,
        owner: &ErStateOwner,
        key: &ByteString,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<Option<(Bytes, LocalMemoryLease)>, Self::Error>> + Send;

    /// One lease for all the keys.
    fn read_er_state_keys_budgeted(
        &mut self,
        owner: &ErStateOwner,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<(Vec<Bytes>, LocalMemoryLease), Self::Error>> + Send;

    fn read_er_signal_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<Option<(SignalResult, LocalMemoryLease)>, Self::Error>> + Send;
}

/// Read transaction to read information about invocations from the underlying storage.
///
/// Important: Implementations must ensure that all read methods return consistent results.
pub trait InvocationReaderTransaction {
    type LocalMemoryPooledJournalStream<'a>: Stream<Item = Result<(JournalEntry, LocalMemoryLease), Self::Error>>
        + Unpin
        + Send
    where
        Self: 'a;
    type LocalMemoryPooledStateStream<'a>: PinnableMemoryStream<Item = Result<(Bytes, Bytes, LocalMemoryLease), Self::Error>>
        + Send
    where
        Self: 'a;
    type Error: InvocationReaderError;

    /// Read only the journal metadata for the given invocation id.
    ///
    /// Returns `None` when either the invocation was not found, or the invocation
    /// is not in `Invoked` state.
    fn read_journal_metadata(
        &mut self,
        invocation_id: &InvocationId,
    ) -> impl Future<Output = Result<Option<JournalMetadata>, Self::Error>> + Send;

    /// Budget-gated journal replay stream.
    ///
    /// Peeks each entry's raw byte size from storage, acquires a
    /// [`LocalMemoryLease`] from `budget` for that size *before* the entry is
    /// decoded, then decodes and yields the entry together with its lease.
    ///
    /// `budget` may be lent to a storage worker until the stream is done or
    /// dropped: the stream keeps it borrowed, and claiming it again afterwards
    /// waits for it to come back.
    fn read_journal_budgeted<'a>(
        &'a self,
        invocation_id: &InvocationId,
        length: EntryIndex,
        journal_kind: JournalKind,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<Self::LocalMemoryPooledJournalStream<'a>, Self::Error>;

    /// Budget-gated state loading stream.
    ///
    /// Acquires a [`LocalMemoryLease`] from `budget` *before* copying each value.
    /// Waits for reclaimable memory when feasible and yields a budget error
    /// otherwise.
    ///
    /// Like [`Self::read_journal_budgeted`], `budget` may be lent to a storage
    /// worker until the stream is done or dropped.
    fn read_state_budgeted<'a>(
        &'a mut self,
        service_id: &ServiceId,
        eager_state_config: &StatePreloadPolicy,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error>;

    // -- Explicit recovery protocol family: the snapshot an attempt starts from. The object's user
    // state to preload is read with [`Self::read_state_budgeted`].

    /// `None` unless the invocation is `Invoked` and on the explicit recovery family.
    fn read_er_metadata(
        &mut self,
        invocation_id: &InvocationId,
    ) -> impl Future<Output = Result<Option<ErAttemptMetadata>, Self::Error>> + Send;

    /// Budget-gated read of the headers and the input of the invocation. A [`LocalMemoryLease`]
    /// is acquired from `budget` for their size *before* they are decoded.
    fn read_er_input_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        budget: &mut LocalMemoryPool,
    ) -> impl Future<Output = Result<Option<ErInput>, Self::Error>> + Send;

    /// Budget-gated loading stream of the owner's state to preload. Like
    /// [`Self::read_state_budgeted`], for the scopes other than the object's user state.
    fn read_er_state_budgeted<'a>(
        &'a mut self,
        owner: &ErStateOwner,
        eager_state_config: &StatePreloadPolicy,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error>;
}

/// Container for the state returned by [`InvocationReaderTransaction::read_state_budgeted`].
/// Contains a stream of state entries and a flag indicating if the state is partial.
pub struct EagerState<S> {
    stream: S,
    partial: bool,
}

impl<S> EagerState<S> {
    /// Create an [`EagerState`] where the provided stream contains only a subset of entries of the given service instance.
    pub fn new_partial(stream: S) -> Self {
        Self {
            stream,
            partial: true,
        }
    }

    /// Create an [`EagerState`] where the provided stream contains all the set of entries of the given service instance.
    pub fn new_complete(stream: S) -> Self {
        Self {
            stream,
            partial: false,
        }
    }

    /// If true, it is not guaranteed the stream will return all the entries for the given service instance.
    pub fn is_partial(&self) -> bool {
        self.partial
    }

    /// Consume the container and return the inner stream.
    pub fn into_inner(self) -> S {
        self.stream
    }
}
