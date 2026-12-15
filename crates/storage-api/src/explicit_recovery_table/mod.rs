// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The state of the explicit recovery protocol family that the state table does not hold: the
//! state of invocations (user and system), the system state of objects, and the signals
//! invocations received.

use std::future::Future;

use bytes::Bytes;

use restate_types::identifiers::{InvocationId, PartitionKey, ServiceId, WithPartitionKey};
use restate_types::journal_v2::SignalResult;

use crate::Result;
use crate::protobuf_types::PartitionStoreProtobufValue;

/// A stored signal: what it carried. Wraps [`SignalResult`] for the storage codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSignal(pub SignalResult);

impl PartitionStoreProtobufValue for StoredSignal {
    type ProtobufType = crate::protobuf_types::v1::ExplicitRecoverySignal;
}

/// Whose state, of the state this table holds. The user state of an object is not here: it is the
/// object's state, in the state table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErStateOwner {
    /// The invocation's state, for user code. It ends with the invocation.
    UserInvocation(InvocationId),
    /// The invocation's state, for the SDK. It ends with the invocation.
    SystemInvocation(InvocationId),
    /// The object's state, for the SDK. It lives as long as the object.
    SystemObject(ServiceId),
}

impl WithPartitionKey for ErStateOwner {
    fn partition_key(&self) -> PartitionKey {
        match self {
            ErStateOwner::UserInvocation(id) | ErStateOwner::SystemInvocation(id) => {
                id.partition_key()
            }
            ErStateOwner::SystemObject(service_id) => service_id.partition_key(),
        }
    }
}

pub trait ReadExplicitRecoveryTable {
    fn get_er_state(
        &mut self,
        owner: &ErStateOwner,
        key: &Bytes,
    ) -> impl Future<Output = Result<Option<Bytes>>> + Send;

    /// Every key of the owner's state, with its value.
    fn get_all_er_state(
        &mut self,
        owner: &ErStateOwner,
    ) -> impl Future<Output = Result<Vec<(Bytes, Bytes)>>> + Send;

    /// The signal `name` number `index` (from 0), if the invocation received it.
    fn get_signal(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
    ) -> impl Future<Output = Result<Option<SignalResult>>> + Send;

    /// The index the next signal of `name` gets: the number of signals of that name received.
    fn next_signal_index(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
    ) -> impl Future<Output = Result<u32>> + Send;
}

pub trait WriteExplicitRecoveryTable {
    fn put_er_state(&mut self, owner: &ErStateOwner, key: &Bytes, value: &Bytes) -> Result<()>;

    fn delete_er_state(&mut self, owner: &ErStateOwner, key: &Bytes) -> Result<()>;

    /// Deletes the owner's state, and nothing else: not the other scopes, not the signals.
    fn delete_all_er_state(&mut self, owner: &ErStateOwner) -> Result<()>;

    fn put_signal(
        &mut self,
        invocation_id: &InvocationId,
        name: &str,
        index: u32,
        result: &SignalResult,
    ) -> Result<()>;

    /// Deletes everything this table holds for the invocation: its state, user and system, and its
    /// signals.
    fn delete_all_explicit_recovery(&mut self, invocation_id: &InvocationId) -> Result<()>;
}
