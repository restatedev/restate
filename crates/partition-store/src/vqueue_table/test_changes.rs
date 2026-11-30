// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A fixed list of the scheduler's changes to two entries, for tests that check
//! what the indexes hold after each kind of change: this crate's checks of the
//! index records, and distributed-datafusion's of the columns a read rebuilds
//! from them.

use restate_clock::UniqueTimestamp;
use restate_clock::time::MillisSinceEpoch;
use restate_storage_api::Transaction;
use restate_storage_api::vqueue_table::stats::EntryStatistics;
use restate_storage_api::vqueue_table::{
    EntryContext, EntryKey, EntryMetadata, EntryStateRef, EntryValue, ReadVQueueTable, Stage,
    Status, StoredEntryRef, WriteVQueueTable,
};
use restate_types::vqueues::{EntryId, EntryKind, EntryTargetRef, HandlerRef, VQueueId};
use restate_util_string::ReString;

use crate::PartitionStore;

/// One change, in the order [`Change::ALL`] applies them to an invocation and a
/// state mutation of the queue `7/q`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// Both enter the inbox, new.
    Create,
    /// The invocation runs, started, holding its queue's lock.
    StageAndStatus,
    /// The invocation's metadata changes alone: it is pinned to the deployment
    /// `dp_pinned`. This writes its entry status only, not its stage record.
    MetadataOnly,
    /// The invocation finishes, succeeded, with that metadata.
    Finish,
    /// The state mutation is deleted.
    Delete,
}

impl Change {
    pub const ALL: [Change; 5] = [
        Change::Create,
        Change::StageAndStatus,
        Change::MetadataOnly,
        Change::Finish,
        Change::Delete,
    ];

    /// Writes the change to `store`, in one transaction, as the scheduler writes
    /// it: the entry status, which maintains the indexes, and the stage record.
    pub async fn apply(self, store: &mut PartitionStore) {
        let qid = VQueueId::custom(7, "q");
        let at = |millis: u64| {
            UniqueTimestamp::try_from_unix_millis(MillisSinceEpoch::new(1_744_010_000_000 + millis))
                .unwrap()
        };
        let invocation = EntryTargetRef::Service {
            scope: None,
            service: "Utils",
            handler: "run",
        };
        let mutation = EntryTargetRef::VirtualObject {
            scope: None,
            service: "Counter",
            key: "k",
            handler: HandlerRef::StateMutation,
        };
        let inbox_key = |kind, byte: u8| {
            EntryKey::new(
                false,
                at(0).to_unix_millis(),
                u64::from(byte),
                EntryId::new(kind, [byte; 16]),
            )
        };
        let (invoked, mutated) = (
            inbox_key(EntryKind::Invocation, 0x11),
            inbox_key(EntryKind::StateMutation, 0x22),
        );
        let running = invoked.acquire_lock();
        let finished = running.release_lock();
        let deployed = EntryMetadata {
            deployment: Some(ReString::from_static("dp_pinned")),
            ..EntryMetadata::default()
        };
        let value = |status, transitioned: u64, metadata: &EntryMetadata| {
            let mut stats = EntryStatistics::new(at(0), invoked.run_at());
            stats.transitioned_at = at(transitioned);
            EntryValue {
                status,
                metadata: metadata.clone(),
                stats,
            }
        };
        let none = EntryMetadata::default();
        let context = |target| EntryContext { qid: &qid, target };

        let mut tx = store.transaction();
        let header = |key: &EntryKey| key.entry_id().to_base_id(qid.partition_key());
        match self {
            Change::Create => {
                for (target, key) in [(&invocation, &invoked), (&mutation, &mutated)] {
                    let new = value(Status::New, 0, &none);
                    tx.put_vqueue_inbox(&qid, Stage::Inbox, key, &new);
                    tx.create_vqueue_entry_status(
                        &context(target),
                        EntryStateRef::from_value(Stage::Inbox, key, &new),
                    );
                }
            }
            Change::StageAndStatus => {
                let before = tx
                    .get_vqueue_entry_status(&header(&invoked))
                    .await
                    .unwrap()
                    .unwrap();
                let started = value(Status::Started, 1_000, &none);
                tx.delete_vqueue_inbox(&qid, Stage::Inbox, &invoked);
                tx.put_vqueue_inbox(&qid, Stage::Running, &running, &started);
                tx.update_vqueue_entry_status(
                    &context(&invocation),
                    StoredEntryRef::from_header(&before),
                    EntryStateRef::from_value(Stage::Running, &running, &started),
                );
            }
            Change::MetadataOnly => {
                let before = tx
                    .get_vqueue_entry_status(&header(&invoked))
                    .await
                    .unwrap()
                    .unwrap();
                tx.update_vqueue_entry_status(
                    &context(&invocation),
                    StoredEntryRef::from_header(&before),
                    EntryStateRef {
                        metadata: &deployed,
                        ..EntryStateRef::from_header(&before)
                    },
                );
            }
            Change::Finish => {
                let before = tx
                    .get_vqueue_entry_status(&header(&invoked))
                    .await
                    .unwrap()
                    .unwrap();
                let succeeded = value(Status::Succeeded, 2_000, &deployed);
                tx.delete_vqueue_inbox(&qid, Stage::Running, &running);
                tx.put_vqueue_inbox(&qid, Stage::Finished, &finished, &succeeded);
                tx.update_vqueue_entry_status(
                    &context(&invocation),
                    StoredEntryRef::from_header(&before),
                    EntryStateRef::from_value(Stage::Finished, &finished, &succeeded),
                );
            }
            Change::Delete => {
                let before = tx
                    .get_vqueue_entry_status(&header(&mutated))
                    .await
                    .unwrap()
                    .unwrap();
                tx.delete_vqueue_inbox(&qid, Stage::Inbox, &mutated);
                tx.delete_vqueue_entry_status(
                    &context(&mutation),
                    StoredEntryRef::from_header(&before),
                );
            }
        }
        tx.commit().await.unwrap();
    }
}
