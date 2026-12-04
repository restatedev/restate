// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::mocks::*;
use crate::row;
use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, LargeStringArray, UInt32Array, UInt64Array};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use googletest::all;
use googletest::prelude::{assert_that, eq};
use prost::Message;
use restate_service_protocol::codec::ProtobufRawEntryCodec;
use restate_service_protocol_v4::entry_codec::ServiceProtocolV4Codec;
use restate_storage_api::Transaction;
use restate_storage_api::journal_table::{JournalEntry, WriteJournalTable};
use restate_storage_api::journal_table_v2::{self, JournalBlobOrigin};
use restate_types::config::Configuration;
use restate_types::identifiers::InvocationId;
use restate_types::invocation::InvocationTarget;
use restate_types::journal::enriched::{
    CallEnrichmentResult, EnrichedEntryHeader, EnrichedRawEntry,
};
use restate_types::journal::{Entry, EntryType, InputEntry};
use restate_types::journal_v2::{self, OutputCommand, OutputResult};
use restate_types::logs::Lsn;
use restate_types::service_protocol;
use restate_types::storage::{StoredRawEntry, StoredRawEntryHeader};
use restate_types::time::MillisSinceEpoch;
use restate_types::vqueues::Seq;

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_entries() {
    let mut engine = MockQueryEngine::create().await;

    let mut tx = engine.partition_store().transaction();
    let journal_invocation_id = InvocationId::mock_random();
    tx.put_journal_entry(
        &journal_invocation_id,
        0,
        &JournalEntry::Entry(ProtobufRawEntryCodec::serialize_enriched(Entry::Input(
            InputEntry {
                headers: vec![],
                value: Default::default(),
            },
        ))),
    )
    .unwrap();
    let invoked_invocation_id = InvocationId::mock_random();
    let invoked_invocation_target = InvocationTarget::mock_virtual_object();
    tx.put_journal_entry(
        &journal_invocation_id,
        1,
        &JournalEntry::Entry(EnrichedRawEntry::new(
            EnrichedEntryHeader::Call {
                is_completed: false,
                enrichment_result: Some(CallEnrichmentResult {
                    invocation_id: invoked_invocation_id,
                    invocation_target: invoked_invocation_target.clone(),
                    completion_retention_time: None,
                    span_context: Default::default(),
                }),
            },
            Bytes::new(),
        )),
    )
    .unwrap();
    tx.put_journal_entry(
        &journal_invocation_id,
        2,
        &JournalEntry::Entry(EnrichedRawEntry::new(
            EnrichedEntryHeader::Run {},
            service_protocol::RunEntryMessage {
                name: "my-side-effect".to_string(),
                result: None,
            }
            .encode_to_vec()
            .into(),
        )),
    )
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);

    let records = engine
        .execute(
            "SELECT id, index, entry_type, name, invoked_id, invoked_target FROM sys_journal ORDER BY id, index",
        )
        .await
        .unwrap()
        .stream
        .collect::<Vec<datafusion::common::Result<RecordBatch>>>()
        .await
        .remove(0)
        .unwrap();

    assert_that!(
        records,
        all!(
            row!(
                0,
                {
                    "id" => LargeStringArray: eq(journal_invocation_id.to_string()),
                    "index" => UInt32Array: eq(0),
                    "entry_type" => LargeStringArray: eq(EntryType::Input.to_string()),
                }
            ),
            row!(
                1,
                {
                    "id" => LargeStringArray: eq(journal_invocation_id.to_string()),
                    "index" => UInt32Array: eq(1),
                    "entry_type" => LargeStringArray: eq(EntryType::Call.to_string()),
                    "invoked_id" => LargeStringArray: eq(invoked_invocation_id.to_string()),
                    "invoked_target" => LargeStringArray: eq(invoked_invocation_target.to_string()),
                }
            ),
            row!(
                2,
                {
                    "id" => LargeStringArray: eq(journal_invocation_id.to_string()),
                    "index" => UInt32Array: eq(2),
                    "entry_type" => LargeStringArray: eq(EntryType::Run.to_string()),
                    "name" => LargeStringArray: eq("my-side-effect")
                }
            )
        )
    );
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn select_count_star() {
    let mut engine = MockQueryEngine::create().await;

    let mut tx = engine.partition_store().transaction();
    let journal_invocation_id = InvocationId::mock_random();
    tx.put_journal_entry(
        &journal_invocation_id,
        0,
        &JournalEntry::Entry(ProtobufRawEntryCodec::serialize_enriched(Entry::Input(
            InputEntry {
                headers: vec![],
                value: Default::default(),
            },
        ))),
    )
    .unwrap();
    tx.put_journal_entry(
        &journal_invocation_id,
        1,
        &JournalEntry::Entry(EnrichedRawEntry::new(
            EnrichedEntryHeader::Call {
                is_completed: false,
                enrichment_result: Some(CallEnrichmentResult {
                    invocation_id: InvocationId::mock_random(),
                    invocation_target: InvocationTarget::mock_virtual_object(),
                    completion_retention_time: None,
                    span_context: Default::default(),
                }),
            },
            Bytes::new(),
        )),
    )
    .unwrap();
    tx.put_journal_entry(
        &journal_invocation_id,
        2,
        &JournalEntry::Entry(EnrichedRawEntry::new(
            EnrichedEntryHeader::Run {},
            service_protocol::RunEntryMessage {
                name: "my-side-effect".to_string(),
                result: None,
            }
            .encode_to_vec()
            .into(),
        )),
    )
    .unwrap();
    tx.commit().await.unwrap();
    drop(tx);

    let records = engine
        .execute("SELECT COUNT(*) AS count FROM sys_journal")
        .await
        .unwrap()
        .stream
        .collect::<Vec<datafusion::common::Result<RecordBatch>>>()
        .await
        .remove(0)
        .unwrap();

    assert_that!(
        records,
        all!(row!(
            0,
            {
                "count" => Int64Array: eq(3)
            }
        ),)
    );
}

#[restate_core::test(flavor = "multi_thread", worker_threads = 2)]
async fn get_blob_output_entry() {
    let mut engine = MockQueryEngine::create().await;
    let mut config = Configuration::pinned().as_ref().clone();
    config.common.experimental.set_write_blob_table(true);
    engine
        .partition_store()
        .verify_and_run_migrations(Default::default(), &config)
        .await
        .unwrap();

    let mut tx = engine.partition_store().transaction();
    let invocation_id = InvocationId::mock_random();
    // Well above the blob overhead, so the output is stored in a blob
    let output = Bytes::from(vec![b'a'; 1024]);
    let raw_entry = journal_v2::Entry::from(OutputCommand {
        result: OutputResult::Success(output.clone()),
        name: "my-output".into(),
    })
    .encode::<ServiceProtocolV4Codec>();
    let raw_length = raw_entry.serialized_length() as u64;
    let blob_id = journal_table_v2::WriteJournalTable::put_journal_entry(
        &mut tx,
        &invocation_id,
        0,
        &StoredRawEntry::new(
            StoredRawEntryHeader::new(MillisSinceEpoch::now()),
            raw_entry,
        ),
        &[],
        Some(JournalBlobOrigin {
            creation_seq: Seq::new(1),
            record_lsn: Lsn::new(2),
        }),
    )
    .unwrap();
    assert!(blob_id.is_some());
    tx.commit().await.unwrap();
    drop(tx);

    let records = engine
        .execute(
            "SELECT entry_type, raw_length, content_blob_id, name, entry_lite_json, entry_json \
             FROM sys_journal",
        )
        .await
        .unwrap()
        .stream
        .collect::<Vec<datafusion::common::Result<RecordBatch>>>()
        .await
        .remove(0)
        .unwrap();

    assert_that!(
        records,
        all!(row!(
            0,
            {
                "entry_type" => LargeStringArray: eq("Command: Output"),
                // Known without reading the blob
                "raw_length" => UInt64Array: eq(raw_length),
                "content_blob_id" => LargeStringArray: eq(blob_id.unwrap().to_string()),
                "name" => LargeStringArray: eq("my-output"),
                "entry_lite_json" => LargeStringArray: eq(r#"{"Command":{"Output":{"result":"Success"}}}"#),
                // The result is read back from the blob
                "entry_json" => LargeStringArray: eq(serde_json::to_string(&journal_v2::Entry::from(OutputCommand {
                    result: OutputResult::Success(output),
                    name: "my-output".into(),
                })).unwrap()),
            }
        ))
    );
}
