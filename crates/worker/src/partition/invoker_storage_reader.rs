// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::pin::Pin;

use bytes::Bytes;
use bytestring::ByteString;
use futures::future::Either;
use futures::{Stream, StreamExt};

use restate_memory::{
    ClaimedMemoryPool, LocalMemoryLease, LocalMemoryPool, NonZeroByteCount, OutOfMemory,
    OutOfMemoryKind, PinnableMapErr, PinnableMemoryStream,
};
use restate_partition_store::{PartitionStore, PartitionStoreSnapshot};
use restate_rocksdb::SinglePoolExecutor;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::explicit_recovery_table::ErStateOwner;
use restate_storage_api::invocation_status_table::InvocationStatus;
use restate_storage_api::{BudgetedReadError, StorageError, journal_table as journal_table_v1};
use restate_types::identifiers::{InvocationId, ServiceId};
use restate_types::invocation::Header;
use restate_types::journal_v2::{InputCommand, SignalResult};
use restate_types::schema::invocation_target::StatePreloadPolicy;
use restate_worker_api::invoker::JournalMetadata;
use restate_worker_api::invoker::invocation_reader::{
    EagerState, ErAttemptMetadata, InvocationReader, InvocationReaderError,
    InvocationReaderTransaction, JournalEntry, JournalKind,
};

#[derive(Debug, thiserror::Error)]
pub enum InvokerStorageReaderError {
    #[error(transparent)]
    Storage(#[from] restate_storage_api::StorageError),
    #[error("outbound memory budget exhausted ({kind}): needed {needed}")]
    OutOfMemory {
        needed: NonZeroByteCount,
        kind: OutOfMemoryKind,
    },
}

impl InvocationReaderError for InvokerStorageReaderError {
    fn budget_exhaustion(&self) -> Option<OutOfMemory> {
        match self {
            Self::OutOfMemory { needed, kind } => Some(OutOfMemory {
                needed: *needed,
                kind: *kind,
            }),
            _ => None,
        }
    }
}

impl From<BudgetedReadError> for InvokerStorageReaderError {
    fn from(e: BudgetedReadError) -> Self {
        match e {
            BudgetedReadError::Storage(e) => Self::Storage(e),
            BudgetedReadError::OutOfMemory { needed, kind } => Self::OutOfMemory { needed, kind },
        }
    }
}

#[derive(Clone)]
pub(crate) struct InvokerStorageReader {
    storage: PartitionStore,
    // Reads what isn't in memory, so that the invoker's tasks don't wait for
    // the disk.
    executor: SinglePoolExecutor,
}

impl InvokerStorageReader {
    /// Reads from `storage`. Its scans and point reads read what isn't in
    /// memory on the workers of `executor`.
    pub(crate) fn new(storage: PartitionStore, executor: SinglePoolExecutor) -> Self {
        InvokerStorageReader { storage, executor }
    }
}

impl InvocationReader for InvokerStorageReader {
    type Transaction<'a> = InvokerStorageReaderTransaction<'a>;
    type Error = InvokerStorageReaderError;

    fn transaction(&mut self) -> Result<Self::Transaction<'_>, Self::Error> {
        // A snapshot gives consistent reads in the presence of concurrent writes.
        let snapshot = self
            .storage
            .snapshot()
            .map_err(|_| InvokerStorageReaderError::Storage(StorageError::OperationalError))?;
        Ok(InvokerStorageReaderTransaction {
            snapshot,
            executor: &self.executor,
        })
    }

    async fn read_journal_entry_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        entry_index: restate_types::identifiers::EntryIndex,
        journal_kind: JournalKind,
        budget: &mut LocalMemoryPool,
    ) -> Result<Option<(JournalEntry, LocalMemoryLease)>, InvokerStorageReaderError> {
        if journal_kind == JournalKind::V2 {
            let result = self
                .storage
                .get_journal_v2_entry_budgeted(*invocation_id, entry_index, budget, &self.executor)
                .await?;
            Ok(result.map(|(entry, lease)| (JournalEntry::JournalV2(entry), lease)))
        } else {
            let result = self
                .storage
                .get_journal_v1_entry_budgeted(invocation_id, entry_index, budget, &self.executor)
                .await?;
            Ok(result.map(|(je, lease)| {
                let entry = match je {
                    journal_table_v1::JournalEntry::Entry(entry) => {
                        JournalEntry::JournalV1(entry.erase_enrichment())
                    }
                    journal_table_v1::JournalEntry::Completion(result) => {
                        JournalEntry::JournalV1Completion(result)
                    }
                };
                (entry, lease)
            }))
        }
    }

    async fn read_state_entry_budgeted(
        &mut self,
        service_id: &ServiceId,
        key: &ByteString,
        budget: &mut LocalMemoryPool,
    ) -> Result<Option<(Bytes, LocalMemoryLease)>, InvokerStorageReaderError> {
        Ok(self
            .storage
            .get_user_state_budgeted(service_id, key, budget, &self.executor)
            .await?)
    }

    async fn read_er_object_state_keys_budgeted(
        &mut self,
        service_id: &ServiceId,
        budget: &mut LocalMemoryPool,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), InvokerStorageReaderError> {
        // A snapshot: the keys are sized, then copied.
        let snapshot = self
            .storage
            .snapshot()
            .map_err(|_| InvokerStorageReaderError::Storage(StorageError::OperationalError))?;
        Ok(snapshot
            .get_user_state_keys_budgeted(service_id, budget)
            .await?)
    }

    async fn read_er_state_entry_budgeted(
        &mut self,
        owner: &ErStateOwner,
        key: &ByteString,
        budget: &mut LocalMemoryPool,
    ) -> Result<Option<(Bytes, LocalMemoryLease)>, InvokerStorageReaderError> {
        Ok(self
            .storage
            .get_er_state_budgeted(owner, key, budget, &self.executor)
            .await?)
    }

    async fn read_er_state_keys_budgeted(
        &mut self,
        owner: &ErStateOwner,
        budget: &mut LocalMemoryPool,
    ) -> Result<(Vec<Bytes>, LocalMemoryLease), InvokerStorageReaderError> {
        // A snapshot: the keys are sized, then copied.
        let snapshot = self
            .storage
            .snapshot()
            .map_err(|_| InvokerStorageReaderError::Storage(StorageError::OperationalError))?;
        Ok(snapshot.get_er_state_keys_budgeted(owner, budget).await?)
    }

    async fn read_er_signal_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
        budget: &mut LocalMemoryPool,
    ) -> Result<Option<(SignalResult, LocalMemoryLease)>, InvokerStorageReaderError> {
        Ok(self
            .storage
            .get_signal_budgeted(invocation_id, name, index, budget, &self.executor)
            .await?)
    }
}

pub(crate) struct InvokerStorageReaderTransaction<'a> {
    snapshot: PartitionStoreSnapshot<'a>,
    executor: &'a SinglePoolExecutor,
}

impl InvocationReaderTransaction for InvokerStorageReaderTransaction<'_> {
    type LocalMemoryPooledJournalStream<'a>
        = Pin<
        Box<dyn Stream<Item = Result<(JournalEntry, LocalMemoryLease), Self::Error>> + Send + 'a>,
    >
    where
        Self: 'a;
    type LocalMemoryPooledStateStream<'a>
        = Pin<
        Box<
            dyn PinnableMemoryStream<Item = Result<(Bytes, Bytes, LocalMemoryLease), Self::Error>>
                + Send
                + 'a,
        >,
    >
    where
        Self: 'a;
    type Error = InvokerStorageReaderError;

    async fn read_journal_metadata(
        &mut self,
        invocation_id: &InvocationId,
    ) -> Result<Option<JournalMetadata>, Self::Error> {
        // These reads leave their disk reads to a storage worker.
        let invocation_status = self
            .snapshot
            .get_invocation_status_cached_or_offload(invocation_id, self.executor)
            .await?;

        let random_seed = invocation_status
            .get_random_seed()
            .unwrap_or_else(|| invocation_id.to_random_seed());

        if let InvocationStatus::Invoked(invoked_status) = invocation_status {
            // Check if using journal v2 by seeing if v2 has any entries
            let has_journal_v2 = self
                .snapshot
                // Just check first entry to determine version
                .has_journal_v2_entry_cached_or_offload(*invocation_id, 0, self.executor)
                .await?;
            let journal_kind = if has_journal_v2 {
                JournalKind::V2
            } else {
                JournalKind::V1
            };

            Ok(Some(JournalMetadata::new(
                invoked_status.journal_metadata.length,
                invoked_status.journal_metadata.span_context,
                invoked_status.pinned_deployment,
                invoked_status.timestamps.modification_time(),
                random_seed,
                journal_kind,
            )))
        } else {
            Ok(None)
        }
    }

    fn read_journal_budgeted<'a>(
        &'a self,
        invocation_id: &InvocationId,
        length: restate_types::identifiers::EntryIndex,
        journal_kind: JournalKind,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<Self::LocalMemoryPooledJournalStream<'a>, Self::Error> {
        if journal_kind == JournalKind::V2 {
            let stream = self.snapshot.get_journal_v2_budgeted(
                *invocation_id,
                length,
                budget,
                self.executor,
            )?;
            Ok(Box::pin(stream.map(|result| {
                let (_, entry, lease) = result?;
                Ok((JournalEntry::JournalV2(entry), lease))
            })))
        } else {
            let stream = self.snapshot.get_journal_v1_budgeted(
                invocation_id,
                length,
                budget,
                self.executor,
            )?;
            Ok(Box::pin(stream.map(|result| {
                result
                    .map(|(_, journal_entry, lease)| {
                        let je = match journal_entry {
                            journal_table_v1::JournalEntry::Entry(entry) => {
                                JournalEntry::JournalV1(entry.erase_enrichment())
                            }
                            journal_table_v1::JournalEntry::Completion(_) => {
                                panic!("should only read entries when reading the journal")
                            }
                        };
                        (je, lease)
                    })
                    .map_err(InvokerStorageReaderError::from)
            })))
        }
    }

    fn read_state_budgeted<'a>(
        &'a mut self,
        service_id: &ServiceId,
        eager_state_config: &StatePreloadPolicy,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error> {
        let (stream, partial) = match eager_state_config {
            // Preload the full state.
            StatePreloadPolicy::All => {
                let stream = self.snapshot.get_all_user_states_budgeted(
                    service_id,
                    budget,
                    self.executor,
                )?;
                let stream = PinnableMapErr::new(stream, InvokerStorageReaderError::from);
                (Either::Left(stream), false)
            }
            // Lazy default: preload only the whitelisted keys via exact point reads and serve
            // everything else on demand, so the result is partial.
            StatePreloadPolicy::Partial(eager_keys) => {
                let stream = self.snapshot.get_user_states_budgeted(
                    service_id,
                    eager_keys.as_ref(),
                    budget,
                    self.executor,
                )?;
                let stream = PinnableMapErr::new(stream, InvokerStorageReaderError::from);
                (Either::Right(stream), true)
            }
        };

        let stream: Self::LocalMemoryPooledStateStream<'a> = Box::pin(stream);
        Ok(if partial {
            EagerState::new_partial(stream)
        } else {
            EagerState::new_complete(stream)
        })
    }

    async fn read_er_metadata(
        &mut self,
        invocation_id: &InvocationId,
    ) -> Result<Option<ErAttemptMetadata>, Self::Error> {
        let status = self
            .snapshot
            .get_invocation_status_cached_or_offload(invocation_id, self.executor)
            .await?;
        let InvocationStatus::Invoked(metadata) = status else {
            return Ok(None);
        };
        Ok(metadata
            .explicit_recovery
            .map(|explicit_recovery_status| ErAttemptMetadata {
                attempt: explicit_recovery_status.attempt,
                pinned_deployment_id: explicit_recovery_status.pinned_deployment_id,
                next_result_id: explicit_recovery_status.next_result_id,
                cancelled: explicit_recovery_status.cancelled,
                span_context: metadata.journal_metadata.span_context,
            }))
    }

    async fn read_er_input_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        budget: &mut LocalMemoryPool,
    ) -> Result<Option<(Vec<Header>, Bytes, LocalMemoryLease)>, Self::Error> {
        // The input is entry 0 of the journal: the only journal entry the family writes before
        // an invocation ends, and always in journal v2.
        let Some((entry, lease)) = self
            .snapshot
            .get_journal_v2_entry_budgeted(*invocation_id, 0, budget, self.executor)
            .await?
        else {
            return Ok(None);
        };
        let input = entry
            .decode::<ServiceProtocolV4Codec, InputCommand>()
            .map_err(|e| StorageError::Conversion(e.into()))?;
        Ok(Some((input.headers, input.payload, lease)))
    }

    fn read_er_state_budgeted<'a>(
        &'a mut self,
        owner: &ErStateOwner,
        eager_state_config: &StatePreloadPolicy,
        budget: ClaimedMemoryPool<'a>,
    ) -> Result<EagerState<Self::LocalMemoryPooledStateStream<'a>>, Self::Error> {
        Ok(match eager_state_config {
            StatePreloadPolicy::All => {
                let stream =
                    self.snapshot
                        .get_all_er_state_budgeted(owner, budget, self.executor)?;
                EagerState::new_complete(Box::pin(PinnableMapErr::new(
                    stream,
                    InvokerStorageReaderError::from,
                )))
            }
            // Only the whitelisted keys, via point reads: the result is partial.
            StatePreloadPolicy::Partial(eager_keys) => {
                let stream = self.snapshot.get_er_states_budgeted(
                    owner,
                    eager_keys.as_ref(),
                    budget,
                    self.executor,
                )?;
                EagerState::new_partial(Box::pin(PinnableMapErr::new(
                    stream,
                    InvokerStorageReaderError::from,
                )))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use bytestring::ByteString;
    use futures::TryStreamExt;

    use super::InvokerStorageReader;
    use restate_memory::{LendableMemoryPool, LocalMemoryPool};
    use restate_partition_store::PartitionStoreManager;
    use restate_rocksdb::RocksDbManager;
    use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
    use restate_storage_api::Transaction;
    use restate_storage_api::explicit_recovery_table::{ErStateOwner, WriteExplicitRecoveryTable};
    use restate_storage_api::invocation_status_table::{
        ExplicitRecoveryStatus, InFlightInvocationMetadata, InvocationStatus,
        WriteInvocationStatusTable,
    };
    use restate_storage_api::journal_table_v2::WriteJournalTable;
    use restate_storage_api::state_table::WriteStateTable;
    use restate_types::identifiers::{DeploymentId, InvocationId, PartitionId};
    use restate_types::invocation::{Header, InvocationTarget};
    use restate_types::journal_v2::{Entry, InputCommand, SignalResult};
    use restate_types::partitions::Partition;
    use restate_types::schema::invocation_target::StatePreloadPolicy;
    use restate_types::sharding::KeyRange;
    use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
    use restate_types::time::MillisSinceEpoch;
    use restate_worker_api::invoker::invocation_reader::{
        InvocationReader, InvocationReaderTransaction,
    };

    #[restate_core::test]
    async fn explicit_recovery_reads() {
        RocksDbManager::init();
        let manager = PartitionStoreManager::create(true).await.unwrap();
        let mut store = manager
            .open(&Partition::new(PartitionId::MIN, KeyRange::FULL), None)
            .await
            .unwrap();

        let target = InvocationTarget::mock_virtual_object();
        let service_id = target.as_keyed_service_id().unwrap();
        let invocation_id = InvocationId::mock_generate(&target);
        let explicit_recovery_status = ExplicitRecoveryStatus {
            attempt: 2,
            pinned_deployment_id: Some(DeploymentId::new()),
            cancelled: true,
            ..ExplicitRecoveryStatus::new()
        };
        let (a, b) = (Bytes::from_static(b"a"), Bytes::from_static(b"b"));
        let headers = vec![Header::new("k", "v")];
        let mut txn = store.transaction();
        txn.put_invocation_status(
            &invocation_id,
            &InvocationStatus::Invoked(InFlightInvocationMetadata {
                invocation_target: target,
                explicit_recovery: Some(explicit_recovery_status.clone()),
                ..InFlightInvocationMetadata::mock()
            }),
        )
        .unwrap();
        txn.put_journal_entry(
            &invocation_id,
            0,
            &StoredRawEntry::new(
                StoredRawEntryHeader::new(MillisSinceEpoch::now()),
                Entry::from(InputCommand {
                    headers: headers.clone(),
                    payload: Bytes::from_static(b"input"),
                    name: Default::default(),
                })
                .encode::<ServiceProtocolV4Codec>(),
            ),
            &[],
            None,
        )
        .unwrap();
        txn.put_user_state(&service_id, &a, Bytes::from_static(b"object"))
            .unwrap();
        let user = ErStateOwner::UserInvocation(invocation_id);
        let system_object = ErStateOwner::SystemObject(service_id.clone());
        txn.put_er_state(&user, &a, &Bytes::from_static(b"1"))
            .unwrap();
        txn.put_er_state(&user, &b, &Bytes::from_static(b"2"))
            .unwrap();
        txn.put_er_state(&system_object, &b, &Bytes::from_static(b"db"))
            .unwrap();
        txn.put_signal(&invocation_id, "approval", 0, &SignalResult::Void)
            .unwrap();
        txn.commit().await.unwrap();

        let executor = store.partition_db().rocksdb().executor().low_pri().clone();
        let mut reader = InvokerStorageReader::new(store, executor);
        let mut budget = LendableMemoryPool::new(LocalMemoryPool::unlimited());

        // In the snapshot an attempt starts from.
        {
            let mut txn = reader.transaction().unwrap();
            let metadata = txn.read_er_metadata(&invocation_id).await.unwrap().unwrap();
            assert_eq!(
                (
                    metadata.attempt,
                    metadata.pinned_deployment_id,
                    metadata.next_result_id,
                    metadata.cancelled
                ),
                (
                    explicit_recovery_status.attempt,
                    explicit_recovery_status.pinned_deployment_id,
                    explicit_recovery_status.next_result_id,
                    explicit_recovery_status.cancelled
                )
            );

            let (read_headers, input, lease) = txn
                .read_er_input_budgeted(&invocation_id, budget.claim().await.into_mut())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (read_headers, input),
                (headers, Bytes::from_static(b"input"))
            );
            assert!(lease.size() > 0);

            // The whole invocation state: complete, with a lease for each entry.
            let state = txn
                .read_er_state_budgeted(&user, &StatePreloadPolicy::All, budget.claim().await)
                .unwrap();
            assert!(!state.is_partial());
            let entries: Vec<_> = state.into_inner().try_collect().await.unwrap();
            assert_eq!(
                entries
                    .iter()
                    .map(|(k, v, lease)| (k.clone(), v.clone(), lease.size() > 0))
                    .collect::<Vec<_>>(),
                vec![
                    (a.clone(), Bytes::from_static(b"1"), true),
                    (b.clone(), Bytes::from_static(b"2"), true)
                ]
            );
            drop(entries);

            // A whitelist: only the keys with a value, and partial.
            let whitelist = StatePreloadPolicy::Partial(vec![
                ByteString::from_static("b"),
                ByteString::from_static("zzz"),
            ]);
            let state = txn
                .read_er_state_budgeted(&user, &whitelist, budget.claim().await)
                .unwrap();
            assert!(state.is_partial());
            let entries: Vec<_> = state.into_inner().try_collect().await.unwrap();
            assert_eq!(
                entries
                    .iter()
                    .map(|(k, v, _)| (k.clone(), v.clone()))
                    .collect::<Vec<_>>(),
                vec![(b.clone(), Bytes::from_static(b"2"))]
            );
            drop(entries);

            // The object's system state is apart from its user state and from the invocation's.
            let state = txn
                .read_er_state_budgeted(
                    &system_object,
                    &StatePreloadPolicy::All,
                    budget.claim().await,
                )
                .unwrap();
            assert!(!state.is_partial());
            let entries: Vec<_> = state.into_inner().try_collect().await.unwrap();
            assert_eq!(
                entries
                    .iter()
                    .map(|(k, v, _)| (k.clone(), v.clone()))
                    .collect::<Vec<_>>(),
                vec![(b.clone(), Bytes::from_static(b"db"))]
            );
        }

        // While the attempt runs: the latest committed state, with a lease for what is read.
        let mut budget = LocalMemoryPool::unlimited();
        let (keys, lease) = reader
            .read_er_object_state_keys_budgeted(&service_id, &mut budget)
            .await
            .unwrap();
        assert_eq!(keys, vec![a.clone()]);
        assert!(lease.size() > 0);
        let (keys, lease) = reader
            .read_er_state_keys_budgeted(&user, &mut budget)
            .await
            .unwrap();
        assert_eq!(keys, vec![a, b.clone()]);
        assert!(lease.size() > 0);
        let (keys, _lease) = reader
            .read_er_state_keys_budgeted(&system_object, &mut budget)
            .await
            .unwrap();
        assert_eq!(keys, vec![b]);
        let (value, lease) = reader
            .read_er_state_entry_budgeted(&user, &ByteString::from_static("b"), &mut budget)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value, Bytes::from_static(b"2"));
        assert_eq!(lease.size(), 2);
        for (owner, key) in [
            (&user, "zzz"),
            (&ErStateOwner::SystemInvocation(invocation_id), "b"),
        ] {
            assert!(
                reader
                    .read_er_state_entry_budgeted(owner, &ByteString::from_static(key), &mut budget)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let (signal, _lease) = reader
            .read_er_signal_budgeted(&invocation_id, "approval", 0, &mut budget)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(signal, SignalResult::Void);
        assert!(
            reader
                .read_er_signal_budgeted(&invocation_id, "approval", 1, &mut budget)
                .await
                .unwrap()
                .is_none()
        );

        // An invocation that is not on the family has no attempt to start.
        let other = InvocationId::mock_random();
        assert!(
            reader
                .transaction()
                .unwrap()
                .read_er_metadata(&other)
                .await
                .unwrap()
                .is_none()
        );
    }
}
