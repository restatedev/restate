// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroU64;

use bytes::Bytes;

use restate_clock::RoughTimestamp;
use restate_partition_store::PartitionStoreManager;
use restate_rocksdb::RocksDbManager;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::Transaction;
use restate_storage_api::blob_table::{BlobBuilder, WriteBlobTable};
use restate_storage_api::journal_table_v2::{JournalBlobOrigin, WriteJournalTable};
use restate_types::blob::{BlobId, BlobKind};
use restate_types::identifiers::{InvocationId, InvocationUuid, PartitionId};
use restate_types::journal_v2::{Entry, OutputCommand, OutputResult};
use restate_types::logs::Lsn;
use restate_types::partition_table::Partition;
use restate_types::sharding::KeyRange;
use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::Seq;

use crate::mocks::{differential_sessions_over, rows};

/// Both engines list every blob of the partition with its header and content,
/// also once released; a blob of a partition key the partition doesn't own isn't,
/// though its store still holds it, as after a split. V2 looks IDs up by key, V1
/// scans only their partitions. A journal entry stored in a blob joins its blob,
/// whose content is the entry's content as V1 shows it. V2 reads blobs in `id`
/// order, so a page by `id` needs no sort.
#[restate_core::test]
async fn blobs_list_their_content_and_join_their_journal_entries() {
    RocksDbManager::init();
    let manager = PartitionStoreManager::create(true).await.unwrap();
    let partition = Partition::new(PartitionId::MIN, KeyRange::new(0, 999));
    let mut store = manager.open(&partition, None).await.unwrap();
    let mut config = restate_types::config::Configuration::default();
    config.common.experimental.set_write_blob_table(true);
    store
        .verify_and_run_migrations(Default::default(), &config)
        .await
        .unwrap();

    // A blob ID holds its creation time to the second.
    let created_at = |n: u64| MillisSinceEpoch::new(1_700_000_000_000 + n * 1000);
    let blob_id = |kind, n: u64, partition_key| {
        let second = RoughTimestamp::from_unix_millis_clamped(created_at(n));
        BlobId::new(kind, second, partition_key, [n as u8; 14])
    };
    let (generic, released, foreign) = (
        blob_id(BlobKind::Generic, 1, 7),
        blob_id(BlobKind::State, 2, 999),
        blob_id(BlobKind::Generic, 3, 1000),
    );
    let blob = |kind, ref_count| {
        BlobBuilder::new(kind).with_ref_count(NonZeroU64::new(ref_count).unwrap())
    };
    let invocation = InvocationId::from_parts(7, InvocationUuid::from_u128(42));
    let output = |size: usize| {
        StoredRawEntry::new(
            StoredRawEntryHeader::new(created_at(0)),
            Entry::from(OutputCommand {
                result: OutputResult::Success(Bytes::from(vec![b'a'; size])),
                name: "out".into(),
            })
            .encode::<ServiceProtocolV4Codec>(),
        )
    };
    let origin = |record_lsn| {
        Some(JournalBlobOrigin {
            creation_seq: Seq::new(1),
            record_lsn: Lsn::new(record_lsn),
        })
    };
    let mut tx = store.transaction();
    let journal = tx
        .put_journal_entry(&invocation, 0, &output(100), &[], origin(2))
        .unwrap()
        .unwrap();
    let inline = tx.put_journal_entry(&invocation, 1, &output(1), &[], origin(3));
    assert!(inline.unwrap().is_none());
    tx.put_blob(
        generic,
        blob(BlobKind::Generic, 3).build(b"hello".as_slice()),
    )
    .unwrap();
    tx.put_blob(released, blob(BlobKind::State, 1).build(b"gone".as_slice()))
        .unwrap();
    tx.decrement_ref_count(released, 1);
    tx.put_blob(foreign, blob(BlobKind::Generic, 1).build(b"far".as_slice()))
        .unwrap();
    tx.commit().await.unwrap();
    drop(tx);

    let [old, new] =
        differential_sessions_over(&manager, vec![(PartitionId::MIN, partition)]).await;
    let entry = rows(
        old.as_ref(),
        "SELECT content_blob_id, raw_length, raw FROM sys_journal WHERE index = 0",
    )
    .await;
    let [[id, length, raw]] = <[_; 1]>::try_from(entry)
        .unwrap()
        .map(|row| <[String; 3]>::try_from(row).unwrap());
    assert_eq!(id, journal.to_string());
    let millis = |n| created_at(n).as_u64().to_string();
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
    let lookup = format!(
        "SELECT kind, content FROM sys_blob WHERE id IN ('{generic}', '{released}', '{foreign}') \
         ORDER BY kind"
    );
    for (sql, expected) in [
        (
            "SELECT id, kind, ref_count, CAST(created_at AS BIGINT) AS millis, content_length, \
             content FROM sys_blob ORDER BY created_at",
            vec![
                vec![
                    id.clone(),
                    "journal".into(),
                    "1".into(),
                    millis(0),
                    length,
                    raw.clone(),
                ],
                vec![
                    generic.to_string(),
                    "generic".into(),
                    "3".into(),
                    millis(1),
                    "5".into(),
                    hex(b"hello"),
                ],
                vec![
                    released.to_string(),
                    "state".into(),
                    "0".into(),
                    millis(2),
                    "0".into(),
                    String::new(),
                ],
            ],
        ),
        // Only the partition's keys are fetched: the foreign blob's ID is not.
        (
            lookup.as_str(),
            vec![
                vec!["generic".to_owned(), hex(b"hello")],
                vec!["state".into(), String::new()],
            ],
        ),
        // V1 scans the partition once per listed key, and each scan keeps only
        // its key's blobs.
        (
            "SELECT id FROM sys_blob WHERE partition_key IN (7, 999) ORDER BY created_at",
            vec![
                vec![id],
                vec![generic.to_string()],
                vec![released.to_string()],
            ],
        ),
        // The blob holds the entry's content.
        (
            "SELECT j.index, b.content FROM sys_journal j \
             JOIN sys_blob b ON b.id = j.content_blob_id",
            vec![vec!["0".to_owned(), raw]],
        ),
    ] {
        for (engine, session) in [("v1", &old), ("v2", &new)] {
            assert_eq!(
                rows(session.as_ref(), sql).await,
                expected,
                "{engine}: {sql}"
            );
        }
    }

    // Blob keys sort like the `id` text: the partition's one lane reads the
    // blobs in text order, and a page by `id`, scanned or looked up, sorts
    // nothing and reads only its rows.
    let read = rows(new.as_ref(), "SELECT id FROM sys_blob").await;
    let mut text = read.clone();
    text.sort();
    assert!(
        read.len() == 3 && read == text,
        "reads_in_text_order: {read:?}"
    );
    for sql in [
        "SELECT id FROM sys_blob ORDER BY id LIMIT 2".to_owned(),
        format!(
            "SELECT id FROM sys_blob WHERE id IN ('{generic}', '{released}', '{journal}') \
             ORDER BY id LIMIT 2"
        ),
    ] {
        let plan = rows(new.as_ref(), &format!("EXPLAIN {sql}"))
            .await
            .concat()
            .join("\n");
        assert!(
            !plan.contains("SortExec") && plan.contains("fetch=2"),
            "pages_by_id_sort_nothing: {sql}\n{plan}"
        );
        let page = rows(new.as_ref(), &sql).await;
        assert_eq!(page, text[..2], "first_ids: {sql}");
        assert_eq!(page, rows(old.as_ref(), &sql).await, "rows_match_v1: {sql}");
    }

    let analyzed = rows(new.as_ref(), &format!("EXPLAIN ANALYZE {lookup}"))
        .await
        .concat()
        .join("\n");
    let read = analyzed
        .lines()
        .find(|line| line.contains("MultiGetExec"))
        .unwrap_or_else(|| panic!("looks_up_ids:\n{analyzed}"));
    assert!(
        read.contains("requested_keys=2") && read.contains("read_rows=2"),
        "{read}"
    );
    // V1 scans only the partitions owning the IDs, once per partition.
    for (ids, partitions) in [
        (format!("'{generic}', '{released}'"), 1),
        (format!("'{foreign}'"), 0),
    ] {
        let plan = rows(
            old.as_ref(),
            &format!("EXPLAIN SELECT id FROM sys_blob WHERE id IN ({ids})"),
        )
        .await
        .concat()
        .join("\n");
        let scan = plan
            .lines()
            .find(|line| line.contains("PartitionedExecutionPlan"))
            .unwrap_or_else(|| panic!("routes_ids_to_their_partition:\n{plan}"));
        assert!(
            scan.contains(&format!(" partitions={partitions},")),
            "{scan}"
        );
    }
}
