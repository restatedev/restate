// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Prepares a partition store for a cluster that was restored from partition snapshots.
//!
//! Such a cluster starts from snapshots alone: its metadata, its logs and the messages in
//! flight between its partitions are gone, and the snapshots of different partitions were taken
//! at different times. A snapshot holds state that only made sense together with what is gone.
//! [`recover_restored_store`] replaces that state once, right after the partition's snapshot
//! was imported and before any partition processor uses the store.

use restate_storage_api::deduplication_table::{
    DedupSequenceNumber, EpochSequenceNumber, ProducerId, WriteDeduplicationTable,
};
use restate_storage_api::fsm_table::{OutboxGap, ReadFsmTable, RestoreMarker, WriteFsmTable};
use restate_storage_api::{StorageError, Transaction};
use restate_types::identifiers::{LeaderEpoch, RestoreId};
use restate_types::logs::{Lsn, SequenceNumber};

use crate::PartitionStore;
use crate::fsm_table::{delete_partition_config_state, get_restore_marker, put_restore_marker};

/// How far a restore moves a partition's next outbox index.
///
/// A partition drops a message from another partition if its index is not above the last one it
/// applied from that sender. A receiver whose snapshot is newer than the sender's has applied
/// indexes that the restored sender would use again. Moving the sender's next index by this
/// much puts its new messages above anything a receiver has seen, unless the sender sent this
/// many messages between the two snapshots. The messages that were in the sender's outbox keep
/// their indexes, so that receivers still drop the ones they already applied.
pub const RESTORE_OUTBOX_JUMP: u64 = 1 << 32;

/// Prepares a store that was just imported from the snapshot that restore `restore_id` pinned
/// for its partition, and returns the marker it left in the store.
///
/// In one commit it
/// - moves the next outbox index by [`RESTORE_OUTBOX_JUMP`], and records the indexes it skipped
///   in the marker;
/// - forgets the last leader epoch and the partition configuration that the snapshot's cluster
///   announced. Both refer to the log of that cluster. The restored partition continues with a
///   new log whose leader epochs start over;
/// - writes the [`RestoreMarker`] with the first LSN of the new log.
///
/// The result depends on the imported snapshot only, so every replica that restores the
/// partition ends up with the same store. A store that already carries a marker of another
/// restore, because it was restored before, is prepared again and keeps the outbox gaps of the
/// earlier restores.
pub(crate) async fn recover_restored_store(
    store: &mut PartitionStore,
    restore_id: RestoreId,
) -> Result<RestoreMarker, StorageError> {
    let applied_lsn = store.get_applied_lsn().await?.unwrap_or(Lsn::INVALID);
    let outbox_seq_number = store.get_outbox_seq_number().await?;
    let next_outbox_seq_number = outbox_seq_number
        .checked_add(RESTORE_OUTBOX_JUMP)
        .ok_or_else(|| {
            StorageError::Generic(anyhow::anyhow!(
                "outbox index {outbox_seq_number} leaves no room for another restore"
            ))
        })?;
    let mut outbox_gaps = get_restore_marker(store)?
        .map(|earlier| earlier.outbox_gaps)
        .unwrap_or_default();
    outbox_gaps.push(OutboxGap {
        start: outbox_seq_number,
        end: next_outbox_seq_number,
    });
    let marker = RestoreMarker {
        restore_id,
        restore_lsn: applied_lsn.next(),
        outbox_gaps,
    };

    let mut txn = store.transaction();
    txn.put_outbox_seq_number(next_outbox_seq_number)?;
    // the value that a store has before its first leader
    txn.put_dedup_seq_number(
        ProducerId::self_producer().clone(),
        &DedupSequenceNumber::Esn(EpochSequenceNumber {
            leader_epoch: LeaderEpoch::INVALID,
            sequence_number: 0,
        }),
    )?;
    delete_partition_config_state(&mut txn)?;
    put_restore_marker(&mut txn, &marker)?;
    txn.commit().await?;

    Ok(marker)
}
