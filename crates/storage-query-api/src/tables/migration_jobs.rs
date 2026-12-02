// Copyright (c) 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use datafusion::arrow::datatypes::DataType;

use restate_clock::time::MillisSinceEpoch;
use restate_types::nodes_config::Role;
use restate_util_string::ReString;

use crate::{ShardingScheme, define_schema};

define_schema! {
    /// The background migration jobs of each partition replica on the worker
    /// nodes, the builds of indexes and the one-time migrations: unfinished ones,
    /// and finished ones for `worker.storage.finished-migration-jobs-retention`
    /// after they finished.
    /// Each replica keeps its own; a replica's rows come from one snapshot of it,
    /// separate from the one `registry` reads, except `blocked_by`, which its
    /// background driver reports apart from the snapshot.
    ///
    /// Jobs that share a walk (`walk`) are each charged the walk's rows examined,
    /// slices, work time and failures, so those columns don't add up across jobs;
    /// `rows_changed` is per job. Rows and slices count committed slices only;
    /// work time and failures also count failed attempts.
    migration_jobs {
        name: "migration_jobs",
        sharding: ShardingScheme::ByNode(Some(Role::Worker)),
        sharding_columns { plain_node_id: PlainNodeId, gen_node_id: GenerationalNodeId },
        columns {
            /// The node holding the replica.
            plain_node_id: ReString => DataType::Utf8,
            /// The node's current generation.
            gen_node_id: ReString => DataType::Utf8,
            /// The partition the replica belongs to.
            partition_id: u32 => DataType::UInt32,
            /// The job's ID: its registry entry's ID, the index it builds or the
            /// migration it runs.
            job_id: u32 => DataType::UInt32,
            /// What the job does: `index_backfill` or `migration`.
            kind: ReString => DataType::Utf8,
            /// The definition it runs: the index it builds, for example
            /// `service_stats/1`, or the migration.
            name: ReString => DataType::Utf8,
            /// `pending` (no slice yet), `running`, `waiting` (between passes),
            /// `completed` or `cancelled`.
            status: ReString => DataType::Utf8,
            /// `active` when this binary's definition fills rows itself, as every
            /// migration does, `passive` when only writes and deletions cover them;
            /// NULL for a definition this binary doesn't know.
            mode: Option<ReString> => DataType::Utf8,
            /// The walk running it, or the last one it was part of, as while it
            /// waits between passes and once it finished: the pass over the
            /// replica's data, by an ID never reused on the replica. The indexes
            /// that start building together share one walk. NULL before it first
            /// joins one.
            walk: Option<u64> => DataType::UInt64,
            /// How far the current pass is through the replica's key range, in percent.
            /// Approximate, never evidence of completion; NULL between passes, before
            /// the first slice, or over a single partition key.
            progress_percent: Option<u32> => DataType::UInt32,
            /// When the current pass should end if it keeps its rate so far: the
            /// time since `pass_started_at`, stretched by how much of the key range
            /// is still ahead. Approximate like `progress_percent`, but from the
            /// exact cursor position, so it can show while that still rounds to 0.
            /// NULL while progress or `pass_started_at` is unknown, or the cursor
            /// hasn't moved yet.
            eta: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Why the job isn't progressing right now, as its replica's
            /// background driver last observed: `background-migrations-disabled`,
            /// `snapshot-export`, `failure-backoff` or `throttled`. Read live,
            /// apart from the other columns. NULL when the driver reports no
            /// reason, which doesn't prove progress, and for finished jobs.
            blocked_by: Option<ReString> => DataType::Utf8,
            /// When the job was created; NULL if unknown.
            created_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// The Restate version that created it; NULL if unknown.
            created_by_version: Option<ReString> => DataType::Utf8,
            /// When its first slice committed; NULL while pending, or if unknown
            /// (for a job rebuilt while running).
            started_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// When the current or last full pass started its first slice; NULL if
            /// unknown, for a job moved onto a pass already under way.
            pass_started_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// When the last full pass ended.
            last_pass_finished_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// When it finished; NULL until then, or if unknown.
            finished_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// When a waiting job may start its next pass; NULL means now.
            next_eligible_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// Full passes that ended.
            passes: u32 => DataType::UInt32,
            /// Source rows its committed slices examined.
            rows_examined: u64 => DataType::UInt64,
            /// Rows its slices changed: for an index backfill, source rows that
            /// gained its token; for a migration, the rows it changed.
            rows_changed: u64 => DataType::UInt64,
            /// Rows the last full pass found it couldn't cover; NULL before one ended.
            rows_uncovered: Option<u64> => DataType::UInt64,
            /// The same count for the full pass before, for the trend.
            rows_uncovered_previous: Option<u64> => DataType::UInt64,
            /// Committed slices.
            slices: u64 => DataType::UInt64,
            /// Work time of its slices and failed attempts, before their commits.
            work_ms: u64 => DataType::UInt64,
            /// When the last slice committed.
            last_slice_at: Option<MillisSinceEpoch> => TimestampMillisecond,
            /// The last slice's work time before its commit.
            last_slice_work_ms: Option<u64> => DataType::UInt64,
            /// Failed attempts: at a slice, or at starting another pass.
            failures: u32 => DataType::UInt32,
            /// Failed attempts since the last committed slice.
            consecutive_failures: u32 => DataType::UInt32,
            /// Why the latest attempt failed; NULL after the next committed slice.
            last_error: Option<ReString> => DataType::Utf8,
            /// When the latest attempt failed; kept after the error clears.
            last_error_at: Option<MillisSinceEpoch> => TimestampMillisecond,
        }
    }
}
