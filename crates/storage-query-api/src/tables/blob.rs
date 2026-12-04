// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_types::blob::{BlobId, BlobKind};
use restate_types::identifiers::{PartitionKey, WithPartitionKey};
use restate_types::time::MillisSinceEpoch;
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// Blobs: large values, such as an invocation's output, stored once outside the journal or
    /// the invocation status, with a count of the references to them.
    ///
    /// One row per blob; only `experimental-enable-write-blob-table` writes them. Query engine V2
    /// shows the content of a journal entry stored in a blob only here: join
    /// `sys_journal.content_blob_id = sys_blob.id`. Since v1.8.2.
    blob {
        name: "sys_blob",
        sharding: ShardingScheme::ByPartitionKey { is_leader_required: false },
        sharding_columns { partition_key: PartitionKey, id: BlobId },
        row: for<'a> BlobView<'a>, append: append_blob,
        columns {
            /// Internal column that is used for partitioning. Can be ignored.
            partition_key: PartitionKey => DataType::UInt64,
            /// The ID of the blob.
            id: BlobId => DataType::Utf8,
            /// What the blob holds: `journal` for a journal entry's content, `state` or `generic`.
            kind: ReString => DataType::Utf8,
            /// How many references hold the blob: 0 once it is released, until compaction
            /// removes it.
            ref_count: u64 => DataType::UInt64,
            /// When the blob was created, to the second: the time its ID holds.
            created_at: MillisSinceEpoch => TimestampMillisecond,
            /// The byte length of `content`. If you only need the length, reading this column is
            /// much cheaper than reading `length(content)`.
            content_length: u64 => DataType::UInt64,
            /// The content of the blob. Empty once the blob is released.
            content: Vec<u8> => DataType::LargeBinary,
        }
    }
}

/// A stored blob: its ID, its header's fields and its content.
pub struct BlobView<'a> {
    pub id: BlobId,
    pub kind: BlobKind,
    pub ref_count: u64,
    pub content: &'a [u8],
}

fn append_blob(builder: &mut BlobBatchBuilder, blob: BlobView<'_>) {
    let mut row = builder.row();
    // Each setter writes only a projected column.
    row.partition_key(blob.id.partition_key());
    row.fmt_id(blob.id);
    row.kind(match blob.kind {
        BlobKind::Generic => "generic",
        BlobKind::Journal => "journal",
        BlobKind::State => "state",
    });
    row.ref_count(blob.ref_count);
    row.created_at(blob.id.second().as_unix_millis().as_u64() as i64);
    row.content_length(blob.content.len() as u64);
    row.content(blob.content);
}
