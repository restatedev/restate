// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The explicit recovery table: the state and the signals of invocations on the explicit recovery
//! protocol family, and the system state of their objects.
//!
//! Every key of an invocation starts with (partition key, invocation uuid), so one prefix holds
//! everything of an invocation and one prefix scan drops it. A `kind` byte follows: 0 for its user
//! state, 1 for its signals, 2 for its system state. The system state of an object has a key kind
//! of its own, `b"eO"`, and is keyed like the object's user state. The key layouts and the key
//! kinds never change.

use bytes::{Bytes, BytesMut};
use bytestring::ByteString;
use futures_util::stream;

use restate_core::io::IoExecutor;
use restate_memory::{
    ClaimedMemoryPool, LentMemoryPool, LocalMemoryLease, LocalMemoryPool, PinnableMemoryStream,
    ReserveMemory, WithPinHandle,
};
use restate_rocksdb::RocksDbReadPerfGuard;
use restate_storage_api::explicit_recovery_table::{
    ErStateOwner, ReadExplicitRecoveryTable, StoredSignal, WriteExplicitRecoveryTable,
};
use restate_storage_api::protobuf_types::{PartitionStoreProtobufValue, ProtobufStorageWrapper};
use restate_storage_api::{BudgetedReadError, Result, StorageError};
use restate_types::Scope;
use restate_types::identifiers::{
    InvocationId, InvocationUuid, PartitionKey, ServiceId, WithPartitionKey,
};
use restate_types::journal_v2::SignalResult;
use restate_types::storage::StorageCodec;

use crate::TableKind::ExplicitRecovery;
use crate::budgeted_reads::{MAX_INLINE_ROWS, budgeted_get, budgeted_keys};
use crate::keys::codecs::{DelimitedBytesCodec, OptionalScopeCodec};
use crate::keys::{
    DecodeTableKey, EncodeTableKey, EncodeTableKeyPrefix, KeyKind, OptionalScope, define_table_key,
};
use crate::offloaded_reads::OffloadedRead;
use crate::scan::PhysicalScan;
use crate::{
    PartitionStore, PartitionStoreSnapshot, PartitionStoreTransaction, StorageAccess, StorageRead,
    TableScan, TableScanIterationDecision,
};

const USER_STATE_KIND: u8 = 0;
const SIGNAL_KIND: u8 = 1;
const SYSTEM_STATE_KIND: u8 = 2;

define_table_key!(
    ExplicitRecovery,
    KeyKind::ExplicitRecovery,
    ErStateKey(
        partition_key: PartitionKey,
        invocation_uuid: InvocationUuid,
        kind: u8,
        state_key: Bytes,
    )
);

define_table_key!(
    ExplicitRecovery,
    KeyKind::ExplicitRecovery,
    ErSignalKey(
        partition_key: PartitionKey,
        invocation_uuid: InvocationUuid,
        kind: u8,
        signal_name: ByteString,
        // `u64::MAX - index`, so the first key under a name's prefix is its highest index.
        reversed_index: u64,
    )
);

define_table_key!(
    ExplicitRecovery,
    KeyKind::ExplicitRecoveryObject,
    ErObjectStateKey(
        partition_key: PartitionKey,
        scope: Option<Scope> => OptionalScope,
        service_name: ByteString,
        service_key: ByteString,
        state_key: Bytes,
    )
);

crate::state_table::state_table!(
    /// The system state of objects, for queries. Keyed like scoped user state.
    ErObjectStateTable,
    ErObjectStateKey,
    |_: &crate::table::ReadMetadata<'_>| true,
    fields [
        "scope": OptionalScopeCodec,
        "service_name": DelimitedBytesCodec,
        "service_key": DelimitedBytesCodec,
        "key": DelimitedBytesCodec,
    ]
);

fn invocation_state_prefix(invocation_id: &InvocationId, kind: u8) -> ErStateKeyBuilder {
    ErStateKey::builder()
        .partition_key(invocation_id.partition_key())
        .invocation_uuid(invocation_id.invocation_uuid())
        .kind(kind)
}

fn object_state_prefix(service_id: &ServiceId) -> ErObjectStateKeyBuilder {
    ErObjectStateKey::builder()
        .partition_key(service_id.partition_key())
        .scope(service_id.scope.clone())
        .service_name(service_id.service_name.clone())
        .service_key(service_id.key.clone())
}

fn decode_invocation_state_key(mut key: &[u8]) -> Result<Bytes> {
    Ok(ErStateKey::deserialize_from(&mut key)?.state_key)
}

fn decode_object_state_key(mut key: &[u8]) -> Result<Bytes> {
    Ok(ErObjectStateKey::deserialize_from(&mut key)?.state_key)
}

/// Runs `$body` with `$key` bound to the stored key of `$state_key` in the owner's state.
macro_rules! with_state_key {
    ($owner:expr, $state_key:expr, |$key:ident| $body:expr) => {
        match $owner {
            ErStateOwner::UserInvocation(invocation_id) => {
                let $key = ErStateKey {
                    partition_key: invocation_id.partition_key(),
                    invocation_uuid: invocation_id.invocation_uuid(),
                    kind: USER_STATE_KIND,
                    state_key: $state_key.clone(),
                };
                $body
            }
            ErStateOwner::SystemInvocation(invocation_id) => {
                let $key = ErStateKey {
                    partition_key: invocation_id.partition_key(),
                    invocation_uuid: invocation_id.invocation_uuid(),
                    kind: SYSTEM_STATE_KIND,
                    state_key: $state_key.clone(),
                };
                $body
            }
            ErStateOwner::SystemObject(service_id) => {
                let $key = ErObjectStateKey {
                    partition_key: service_id.partition_key(),
                    scope: service_id.scope.clone(),
                    service_name: service_id.service_name.clone(),
                    service_key: service_id.key.clone(),
                    state_key: $state_key.clone(),
                };
                $body
            }
        }
    };
}

/// Runs `$body` with `$prefix` bound to the prefix of the keys of the owner's state, and
/// `$decode` to the function that gives back the state key of one of them.
macro_rules! with_state_prefix {
    ($owner:expr, |$prefix:ident, $decode:ident| $body:expr) => {
        match $owner {
            ErStateOwner::UserInvocation(invocation_id) => {
                let $prefix = invocation_state_prefix(invocation_id, USER_STATE_KIND);
                let $decode = decode_invocation_state_key;
                $body
            }
            ErStateOwner::SystemInvocation(invocation_id) => {
                let $prefix = invocation_state_prefix(invocation_id, SYSTEM_STATE_KIND);
                let $decode = decode_invocation_state_key;
                $body
            }
            ErStateOwner::SystemObject(service_id) => {
                let $prefix = object_state_prefix(service_id);
                let $decode = decode_object_state_key;
                $body
            }
        }
    };
}

fn signal_key(invocation_id: &InvocationId, name: &str, index: u32) -> ErSignalKey {
    ErSignalKey {
        partition_key: invocation_id.partition_key(),
        invocation_uuid: invocation_id.invocation_uuid(),
        kind: SIGNAL_KIND,
        signal_name: ByteString::from(name),
        reversed_index: u64::MAX - u64::from(index),
    }
}

fn get_er_state<S: StorageRead>(
    storage: &mut S,
    owner: &ErStateOwner,
    state_key: &Bytes,
) -> Result<Option<Bytes>> {
    let _x = RocksDbReadPerfGuard::new("get-er-state");
    with_state_key!(owner, state_key, |key| storage
        .get_kv_raw(key, |_, v| Ok(v.map(Bytes::copy_from_slice))))
}

fn get_all_er_state<S: StorageRead>(
    storage: &mut S,
    owner: &ErStateOwner,
) -> Result<Vec<(Bytes, Bytes)>> {
    let _x = RocksDbReadPerfGuard::new("get-all-er-state");
    with_state_prefix!(owner, |prefix, decode| storage
        .for_each_key_value_in_place(TableScan::Prefix(prefix), |k, v| {
            TableScanIterationDecision::Emit(decode(k).map(|key| (key, Bytes::copy_from_slice(v))))
        })?
        .into_iter()
        .collect())
}

fn get_signal<S: StorageRead>(
    storage: &mut S,
    invocation_id: &InvocationId,
    name: &str,
    index: u32,
) -> Result<Option<SignalResult>> {
    let _x = RocksDbReadPerfGuard::new("get-er-signal");
    Ok(storage
        .get_value_proto::<_, StoredSignal>(signal_key(invocation_id, name, index))?
        .map(|s| s.0))
}

fn next_signal_index<S: StorageRead>(
    storage: &mut S,
    invocation_id: &InvocationId,
    name: &str,
) -> Result<u32> {
    let _x = RocksDbReadPerfGuard::new("next-er-signal-index");
    let prefix = ErSignalKey::builder()
        .partition_key(invocation_id.partition_key())
        .invocation_uuid(invocation_id.invocation_uuid())
        .kind(SIGNAL_KIND)
        .signal_name(ByteString::from(name));
    storage.get_first_blocking(TableScan::Prefix(prefix), |item| match item {
        None => Ok(0),
        Some((mut k, _)) => {
            let key = ErSignalKey::deserialize_from(&mut k)?;
            let highest = u64::MAX - key.reversed_index;
            Ok(u32::try_from(highest + 1).expect("signal index to fit in u32"))
        }
    })
}

/// Deletes every key under the prefix.
fn delete_prefix<S: StorageAccess, K: EncodeTableKeyPrefix>(
    storage: &mut S,
    prefix: K,
) -> Result<()> {
    let _x = RocksDbReadPerfGuard::new("delete-er-prefix");
    // No range deletes in a transaction: delete key by key.
    let keys = storage.for_each_key_value_in_place(TableScan::Prefix(prefix), |k, _| {
        TableScanIterationDecision::Emit(Ok(Bytes::copy_from_slice(k)))
    })?;
    for key in keys {
        storage.delete_cf(ExplicitRecovery, key?)?;
    }
    Ok(())
}

macro_rules! impl_read {
    ($ty:ty) => {
        impl ReadExplicitRecoveryTable for $ty {
            async fn get_er_state(
                &mut self,
                owner: &ErStateOwner,
                key: &Bytes,
            ) -> Result<Option<Bytes>> {
                self.assert_partition_key(owner)?;
                get_er_state(self, owner, key)
            }

            async fn get_all_er_state(
                &mut self,
                owner: &ErStateOwner,
            ) -> Result<Vec<(Bytes, Bytes)>> {
                self.assert_partition_key(owner)?;
                get_all_er_state(self, owner)
            }

            async fn get_signal(
                &mut self,
                invocation_id: &InvocationId,
                name: &str,
                index: u32,
            ) -> Result<Option<SignalResult>> {
                self.assert_partition_key(invocation_id)?;
                get_signal(self, invocation_id, name, index)
            }

            async fn next_signal_index(
                &mut self,
                invocation_id: &InvocationId,
                name: &str,
            ) -> Result<u32> {
                self.assert_partition_key(invocation_id)?;
                next_signal_index(self, invocation_id, name)
            }
        }
    };
}

impl_read!(PartitionStore);
impl_read!(PartitionStoreTransaction<'_>);
impl_read!(PartitionStoreSnapshot<'_>);

impl WriteExplicitRecoveryTable for PartitionStoreTransaction<'_> {
    fn put_er_state(
        &mut self,
        owner: &ErStateOwner,
        state_key: &Bytes,
        value: &Bytes,
    ) -> Result<()> {
        self.assert_partition_key(owner)?;
        with_state_key!(owner, state_key, |key| self.put_kv_raw(key, value))
    }

    fn delete_er_state(&mut self, owner: &ErStateOwner, state_key: &Bytes) -> Result<()> {
        self.assert_partition_key(owner)?;
        with_state_key!(owner, state_key, |key| self.delete_key(&key))
    }

    fn delete_all_er_state(&mut self, owner: &ErStateOwner) -> Result<()> {
        self.assert_partition_key(owner)?;
        with_state_prefix!(owner, |prefix, _decode| delete_prefix(self, prefix))
    }

    fn put_signal(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
        result: &SignalResult,
    ) -> Result<()> {
        self.assert_partition_key(invocation_id)?;
        self.put_kv_proto_owned(
            signal_key(invocation_id, name, index),
            StoredSignal(result.clone()),
        )
    }

    fn delete_all_explicit_recovery(&mut self, invocation_id: &InvocationId) -> Result<()> {
        self.assert_partition_key(invocation_id)?;
        delete_prefix(
            self,
            ErStateKey::builder()
                .partition_key(invocation_id.partition_key())
                .invocation_uuid(invocation_id.invocation_uuid()),
        )
    }
}

// -- Budget-gated reads, for the invoker.

/// The stored key of `key`, as bytes.
fn encode<K: EncodeTableKey>(key: &K) -> Bytes {
    let mut buf = BytesMut::with_capacity(key.serialized_length());
    key.serialize_to(&mut buf);
    buf.freeze()
}

/// The key kind of `key`, and its stored key.
fn encode_with_kind<K: EncodeTableKey>(key: &K) -> (KeyKind, Bytes) {
    (K::KEY_KIND, encode(key))
}

/// The key kind and the stored key of `state_key` in the owner's state.
fn encoded_state_key(owner: &ErStateOwner, state_key: &Bytes) -> (KeyKind, Bytes) {
    with_state_key!(owner, state_key, |key| encode_with_kind(&key))
}

/// Gives back the state key of a stored key.
type DecodeStateKey = fn(&[u8]) -> Result<Bytes>;

/// The scan of the owner's state, and the function that gives back the state key of one of its
/// keys.
fn state_scan(owner: &ErStateOwner) -> (PhysicalScan<Bytes>, DecodeStateKey) {
    with_state_prefix!(owner, |prefix, decode| (
        TableScan::Prefix(prefix).into(),
        decode as DecodeStateKey
    ))
}

/// Budget-gated point read of a key of the owner's state: reserves the size of the key and the
/// value before copying the value out.
async fn get_er_state_budgeted<S: OffloadedRead, B: ReserveMemory>(
    storage: &S,
    owner: &ErStateOwner,
    key: &ByteString,
    budget: &mut B,
    executor: &(impl IoExecutor + Sync),
) -> std::result::Result<Option<(Bytes, LocalMemoryLease)>, BudgetedReadError> {
    let (key_kind, stored_key) = encoded_state_key(owner, key.as_bytes());
    budgeted_get(
        storage,
        "get-er-state-budgeted",
        key_kind,
        &stored_key,
        budget,
        executor,
        |value| key.len() + value.len(),
        |value, lease| Ok((Bytes::copy_from_slice(value), lease)),
    )
    .await
}

impl PartitionStore {
    /// Budget-gated point read of a key of the owner's state.
    ///
    /// The [`LocalMemoryLease`], for the size of the key and the value, is acquired from
    /// `budget` **before** the value is copied out. Waits for reclaimable memory when the
    /// reservation is feasible, and returns a budget error otherwise.
    pub async fn get_er_state_budgeted(
        &mut self,
        owner: &ErStateOwner,
        key: &ByteString,
        budget: &mut LocalMemoryPool,
        executor: &(impl IoExecutor + Sync),
    ) -> std::result::Result<Option<(Bytes, LocalMemoryLease)>, BudgetedReadError> {
        self.assert_partition_key(owner)?;
        get_er_state_budgeted(self, owner, key, budget, executor).await
    }

    /// Budget-gated point read of the signal `name` number `index`. The [`LocalMemoryLease`],
    /// for the size of the stored signal, is acquired from `budget` **before** it is decoded.
    pub async fn get_signal_budgeted(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
        budget: &mut LocalMemoryPool,
        executor: &(impl IoExecutor + Sync),
    ) -> std::result::Result<Option<(SignalResult, LocalMemoryLease)>, BudgetedReadError> {
        self.assert_partition_key(invocation_id)?;
        let storage: &Self = self;
        budgeted_get(
            storage,
            "get-er-signal-budgeted",
            KeyKind::ExplicitRecovery,
            &encode(&signal_key(invocation_id, name, index)),
            budget,
            executor,
            <[u8]>::len,
            |mut value, lease| {
                let decoded: ProtobufStorageWrapper<
                    <StoredSignal as PartitionStoreProtobufValue>::ProtobufType,
                > = StorageCodec::decode(&mut value)
                    .map_err(|err| StorageError::Generic(err.into()))?;
                let signal: StoredSignal = decoded
                    .0
                    .try_into()
                    .map_err(|err| StorageError::Conversion(anyhow::Error::from(err)))?;
                Ok((signal.0, lease))
            },
        )
        .await
    }
}

impl PartitionStoreSnapshot<'_> {
    /// Budget-gated list of the keys of the owner's state, with one [`LocalMemoryLease`] for all
    /// of them. It is acquired from `budget` **before** the keys are copied out.
    pub async fn get_er_state_keys_budgeted(
        &self,
        owner: &ErStateOwner,
        budget: &mut LocalMemoryPool,
    ) -> std::result::Result<(Vec<Bytes>, LocalMemoryLease), BudgetedReadError> {
        self.assert_partition_key(owner)?;
        with_state_prefix!(owner, |prefix, decode| budgeted_keys(
            || self.iterator_from(TableScan::Prefix(prefix.clone())),
            budget,
            decode,
        )
        .await)
    }

    /// Budget-gated stream of the owner's state.
    ///
    /// Each entry's raw byte size is peeked **before** it is decoded: a [`LocalMemoryLease`] is
    /// acquired from `budget` for that size, and only then is the entry copied out.
    ///
    /// `budget` may be lent to a worker of `executor` until the stream is done or dropped: the
    /// stream keeps it borrowed, and claiming it again afterwards waits for it to come back.
    pub fn get_all_er_state_budgeted<'a>(
        &'a self,
        owner: &ErStateOwner,
        budget: ClaimedMemoryPool<'a>,
        executor: &(impl IoExecutor + Sync),
    ) -> Result<
        impl PinnableMemoryStream<
            Item = std::result::Result<(Bytes, Bytes, LocalMemoryLease), BudgetedReadError>,
        > + Send
        + 'a,
    > {
        self.assert_partition_key(owner)?;
        let (scan, decode) = state_scan(owner);
        self.prepare_budgeted_scan(
            "get-all-er-state-budgeted",
            scan,
            budget,
            |key, value| key.len() + value.len(),
            move |key, value, lease| {
                TableScanIterationDecision::Emit(
                    decode(key).map(|key| (key, Bytes::copy_from_slice(value), lease)),
                )
            },
            |_| None,
        )
        .run_cached_then_offload(MAX_INLINE_ROWS, executor)
    }

    /// Budget-gated point reads of `keys` of the owner's state, in order. Keys without a value
    /// are omitted. Each key is read when the stream is polled for it, and its
    /// [`LocalMemoryLease`] is acquired **before** its value is copied out.
    ///
    /// `budget` is lent to the stream until it's dropped. The stream owns its keys. A key that
    /// isn't in memory is read by a worker of `executor`.
    pub fn get_er_states_budgeted<'a>(
        &'a self,
        owner: &ErStateOwner,
        keys: &[ByteString],
        budget: ClaimedMemoryPool<'a>,
        executor: &'a (impl IoExecutor + Sync),
    ) -> Result<
        impl PinnableMemoryStream<
            Item = std::result::Result<(Bytes, Bytes, LocalMemoryLease), BudgetedReadError>,
        > + Send
        + 'a,
    > {
        self.assert_partition_key(owner)?;
        // Own the keys, so that the stream doesn't borrow the caller's.
        let keys = keys.to_vec();
        let (budget, pins) = budget.lend();
        let reads = ErStateReads {
            snapshot: self,
            owner: owner.clone(),
            keys: keys.into_iter(),
            budget,
            executor,
        };
        let rows = stream::try_unfold(reads, |mut reads| async move {
            Ok(reads.next().await?.map(|row| (row, reads)))
        });
        Ok(WithPinHandle::new(rows, pins))
    }
}

/// The point reads behind [`PartitionStoreSnapshot::get_er_states_budgeted`].
struct ErStateReads<'a, 'b, E> {
    snapshot: &'a PartitionStoreSnapshot<'b>,
    owner: ErStateOwner,
    keys: std::vec::IntoIter<ByteString>,
    budget: LentMemoryPool,
    executor: &'a E,
}

impl<E: IoExecutor + Sync> ErStateReads<'_, '_, E> {
    /// Reads the next key that has a value.
    async fn next(
        &mut self,
    ) -> std::result::Result<Option<(Bytes, Bytes, LocalMemoryLease)>, BudgetedReadError> {
        for key in self.keys.by_ref() {
            let row = get_er_state_budgeted(
                self.snapshot,
                &self.owner,
                &key,
                &mut self.budget,
                self.executor,
            )
            .await?;
            if let Some((value, lease)) = row {
                return Ok(Some((key.into_bytes(), value, lease)));
            }
        }
        Ok(None)
    }
}
