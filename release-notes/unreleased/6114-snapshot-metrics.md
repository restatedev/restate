# Release Notes for PR #6114: Metrics for the storage snapshots held on partition stores

## New Feature

### What Changed

Each node now exports how many RocksDB snapshots its partition stores hold, and
how old the oldest of them is:

| Metric | Meaning |
|---|---|
| `restate_rocksdb_num_snapshots` | Snapshots open on a partition-store database, by `db` |
| `restate_rocksdb_snapshot_max_age_seconds` | How long ago the oldest of them was taken, by `db`, or 0 |
| `restate_query_snapshots` | Snapshots that SQL queries hold on the node's partitions |
| `restate_query_snapshot_max_age_seconds` | How long ago the oldest of them was taken, or 0 |

The `db` label is `db` when all partitions of a node share one database, and
`db-<partition>` when each partition has its own (`worker.use-multi-db-layout`).
Other databases, such as the log server's, don't report these metrics.

### Why This Matters

While a snapshot is open, compactions keep every version of the data it can
see, so the partition store can't reclaim the space of data that was updated or
deleted since. A snapshot age that keeps growing points at a reader that never
finishes. When all partitions share one database, a single old snapshot holds
back all of them; with a database per partition, only its own.

When `restate_query_snapshot_max_age_seconds` is as large as the oldest
`restate_rocksdb_snapshot_max_age_seconds`, an SQL query holds that snapshot.
`restate_query_running_max_age_seconds` and
`restate_query_task_max_busy_seconds` then help find the query.

### Impact on Users

- No configuration is needed. The values are computed when the metrics endpoint
  is scraped.
- Snapshots that Restate takes itself count too, so the `restate_rocksdb_*`
  metrics can show snapshots while no query runs.

### Migration Guidance

None.
