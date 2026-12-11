# DataFusion Query Engine

This document describes how the SQL query engine works in Restate, covering the architecture, the path of a query through the system, optimizations, and future improvement opportunities.

## Overview

Restate integrates [Apache DataFusion](https://datafusion.apache.org/) to provide SQL querying capabilities over internal state. The query engine is exposed via the `/query` endpoint on the admin service and is used by:

- **CLI**: The `restate sql` command for interactive queries
- **Web UI**: For introspecting invocations, state, and other system data

The query engine enables users to inspect invocation status, state, journals, and other internal data using standard SQL.

## Architecture

### Two-Tier Distributed Scanning

The query engine uses a two-tier architecture:

```
┌─────────────────────────────────────────────────────────────────┐
│                         Admin Node                              │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                 RestateQuerySession                       │  │
│  │  - DataFusion SessionContext                              │  │
│  │  - SQL parsing, planning, optimization                    │  │
│  │  - Accumulations, joins, aggregations                     │  │
│  └───────────────────────────────────────────────────────────┘  │
│                              │                                  │
│                    ┌─────────┴─────────┐                        │
│                    │                   │                        │
│              Local Scan          Remote Scan                    │
│           (colocated PP)       (via network)                    │
└────────────────────┼───────────────────┼────────────────────────┘
                     │                   │
                     ▼                   ▼
          ┌──────────────────┐   ┌──────────────────┐
          │  Worker Node A   │   │  Worker Node B   │
          │  (Partition 1)   │   │  (Partition 2)   │
          │                  │   │                  │
          │  RocksDB scan    │   │  RocksDB scan    │
          │  + deserialize   │   │  + deserialize   │
          │  on IO threads   │   │  on IO threads   │
          └──────────────────┘   └──────────────────┘
```

**Key principle**: The query engine (accumulations, joins, operators) always runs on the admin node. Workers are "dumb" - they only scan data from RocksDB and apply post-scan filters.

### Key Components

| Component | Location | Description |
|-----------|----------|-------------|
| `DataFusionEnv` | `storage-query-datafusion/src/environment.rs` | Shared runtime and provider inventory |
| `DataFusionQueryEngine` | `storage-query-datafusion/src/context.rs` | Session admission over the shared inventory |
| `RestateQuerySession` | `storage-query-datafusion/src/context.rs` | Request-owned DataFusion context and catalog |
| `PartitionedTableProvider` | `storage-query-datafusion/src/table_providers.rs` | DataFusion `TableProvider` for partitioned tables |
| `RemoteScannerManager` | `storage-query-datafusion/src/remote_query_scanner_manager.rs` | Routes scans to local or remote partitions |
| `RemotePartitionsScanner` | `storage-query-datafusion/src/remote_query_scanner_manager.rs` | Decides local vs remote execution per partition |
| `LocalPartitionsScanner` | `storage-query-datafusion/src/partition_store_scanner.rs` | Scans local RocksDB partitions |
| `ScanLocalPartition` | `storage-query-datafusion/src/partition_store_scanner.rs` | Trait defining how each table scans its data |
| `ScannerTask` | `storage-query-datafusion/src/scanner_task.rs` | Server-side task handling remote scan requests |

### Tables

Table names below are unqualified SQL names (see `storage-query-datafusion/src/catalog/`).
`UserTables` uses `restate.public` for the Admin HTTP `/query` endpoint and snapshot queries.
`ClusterTables` uses `restate.cluster` for cluster-operations queries through gRPC, including
`restatectl sql`. Cluster gRPC selects the cluster schema in its session options, so `SELECT * FROM partitions`
continues to work in `restatectl`; it can also be written as
`SELECT * FROM restate.cluster.partitions`.

The catalog groups declare those default SQL names separately from provider construction.
Remote scanner identifiers remain unqualified (for example, `loglet_workers`); SQL namespaces
and aliases are separate from wire identities.

### Provider inventory and session catalogs

`DataFusionEnv` clones share a `DashMap` of stable identities to providers and canonical SQL names, plus
the DataFusion runtime and memory pool. Components populate the inventory when their dependencies
are ready.
Duplicate identities are rejected.

`QueryEngineTable` is the marker for a stable identity. `define_table!` generates these markers.
Table implementations construct providers and local scanners; `UserTables` and `ClusterTables`
populate the inventory through `DataFusionEnv::register_tables` and `TableInventoryBuilder`.
Engine construction is independent of registration and does not retain an exposure list.

For each session, `SessionOptions.schemas` selects registered tables by their canonical schema,
defaulting to `public`. Selecting both `public` and `cluster` exposes both from the same inventory.
`SessionOptions.default_schema` independently overrides unqualified name resolution.
`SessionOptions.tables` can replace schema selection with explicit `SessionTable` bindings from
inventory identities to SQL names. `None` selects schemas; `Some` with an empty list exposes
no application tables. Missing inventory entries are omitted. The environment clones each available
provider into fresh catalog/schema containers and releases every map guard before planning or
execution. Later registrations affect new sessions; existing catalogs remain stable.

Views are bound once during component registration against a temporary catalog of their dependencies.
The resulting view provider is retained in the inventory. A session can expose a view under another
name without exposing its base tables: the logical plan retains their provider references. This exposes
the view's defined result, not session-specific restrictions on separately exposed base tables.
Rows are still read at execution time; this does not materialize data or create a database snapshot.

`disable-config-sql-table` is evaluated when a session is created. Existing sessions keep their
original table visibility. The provider and node-local scanner remain registered independently.
Cluster tables are registered on admin nodes independently of controller placement. Without a
local controller watcher, `partition_state` retains its schema and returns no rows.

### Query metadata and diagnostics

`QuerySession::session_id()` exposes the server-generated session identity before planning.
Each `QueryResult` includes fixed `QueryMetadata` (session ID, query timestamp, collected request headers, redacted SQL, and planning
duration) and an independently cloneable `Arc<dyn QueryDiagnostics>`. Clone the handle before
moving the record-batch stream into a response writer; `snapshot()` returns owned values.

Each `execute()` allocates a native `UniqueTimestamp` as `query_ts` before parsing. `DataFusionEnv`
owns an atomic `HlcClock`; environment clones and their sessions share it. Failed planning attempts
advance the clock too. The pair `(session_id, query_ts)` identifies an execution across independently
created environments. Query execution requires the binary's `ClockUpkeep` to be running.
Tests inject `MockClock` using `DataFusionEnv::with_mock_clock` (available through `test-util`),
so they can freeze or advance physical time without an upkeep thread.

`QueryMetadata.query_ts` retains the timestamp as a native value. The execution's cloned DataFusion
session state carries it as a typed `SessionConfig` extension, inherited by planning and task contexts:
`TaskContext::session_config().get_extension::<UniqueTimestamp>()`. Shared providers and the reusable
session state do not hold a mutable current-query timestamp. Tracing and execution/failure logs emit its raw
`u64` value alongside the session ID. Remote propagation and snapshot binding are follow-up work;
the timestamp does not yet establish a storage snapshot or a consistent cluster-wide read cutoff.

`snapshot()` returns only output row/batch counts, status, execution wall time, and total wall
time including planning. It is allocation-free and never traverses the physical plan. Total time
starts at entry to `QuerySession::execute` and ends with the output stream; it excludes session
creation and any subsequent response serialization. Consumer backpressure is included.

`plan_metrics()` builds the physical operator tree with native DataFusion `MetricsSet`s only
when requested. `storage-query-api::metrics` re-exports the native metrics API from
`datafusion-physical-expr-common`. Names, labels, partitions, categories, and custom values are
preserved without conversion. Each call reads the metric sets afresh because partitions can
register metrics lazily. Set membership is snapshotted, but the contained counters remain live.
`warnings()` independently copies node warnings; the gRPC warning response does not materialize
operator metrics. Values are not aggregated across operators: summing output rows would double
count, and compute time is not query wall time. Operator counters are read independently;
they are not a globally atomic snapshot. Remote scanner internals are not included without
additional protocol support.

The output stream tracks `Running`, `Completed`, `Failed`, and `Cancelled`. It releases the
execution stream before publishing a terminal state, including on early drop. Retaining a
diagnostics handle retains the physical plan, not the execution stream. Terminal status and
wall time describe the output stream's lifetime; asynchronous cleanup can still update operator
metrics or warnings afterwards. Reading warnings does not drain them. Summary snapshots are
copied values; detailed DataFusion metric sets retain live counters.

HTTP `/query` and cluster query gRPC use the same internal diagnostic-context allow-list in
`admin/src/query_context.rs`. These request headers are not part of the public OpenAPI contract:

- `x-restate-query-client`: `ui` (the web UI), `restate-cli` or `restatectl`, and for the node's
  own queries `index-catalog` or `storage-accounting`
- `x-restate-query-origin`: `user` for SQL a person wrote (the UI's SQL page, `restate sql`,
  `restatectl sql`), `built-in` for the queries a client or the node generates itself
- `x-restatecloud-user-id`
- `x-restatecloud-environment-id`
- `x-restatecloud-caller-principal`

The collected values are stored in `SessionOptions.headers` and carried into `QueryMetadata.headers`
as a native `http::HeaderMap`. Header-name lookup is case-insensitive, repeated values are preserved,
and values are retained without text conversion. Missing headers remain absent and headers outside
the allow-list are not collected. These are opaque, caller-supplied diagnostic context, not
authorization or admission inputs. The execution log includes the collected header map.

Both transports return `x-restate-query-session-id` on successful responses; HTTP also includes it
on planning and first-batch errors after session creation. Clients need to send these identifiers
explicitly; the server does not infer them from SQL or user-agent strings.

The snapshot API is the foundation for opt-in metrics delivery. The JSON/Arrow response bodies
and gRPC messages do not yet carry metrics; defining the request flag and wire representation
is a separate step. Existing gRPC node warnings are read through the diagnostics handle.

A query logs "Executing query" once its SQL parses, and "Query finished" exactly once when it ends,
under the `query_engine` target. In between, the node's metrics count it as running:

- `restate_query_running`: the queries this node coordinates that run now, whether planning,
  executing or waiting for their consumer.
- `restate_query_running_max_age_seconds`: how long the oldest of them has run, or 0. A query that
  never ends, stuck in the engine or held by a consumer that stopped reading, keeps growing it.
- `restate_query_duration_seconds`: how long finished queries ran, by `status` (`completed`,
  `failed` or `cancelled`). SQL that doesn't parse ends as `failed` without running.

The gauges are computed when the metrics endpoint is scraped.

In engine V2, each node reports the query tasks it runs for coordinators, itself included, every
10 seconds:

- `restate_query_tasks`: the tasks installed now, by `state`: `busy` serving a coordinator's
  request, or `idle`. A coordinator closes its tasks when its query ends; a task idle for 5 minutes
  is closed too, and counted in `restate_query_tasks_reaped_total`.
- `restate_query_task_max_age_seconds`: since the oldest task was installed.
- `restate_query_task_max_busy_seconds`: the longest a task has served requests without a pause.
  A busy task is never reaped, so one stuck in a request keeps growing it.
- `restate_query_task_requests`: the requests and closings the node serves now, including those
  of tasks already closed or reaped.

A query read takes a RocksDB snapshot of each partition it reads when the partition's processor
admits it, and holds it until its last cursor or storage job is dropped. While a snapshot lives,
compactions keep every version it sees in its database: every partition of the node in the
single-database layout, or only its own partition in the multi-db layout
(`worker.use-multi-db-layout`). Each node reports, over all of its partitions:

- `restate_query_snapshots`: the snapshots query reads hold now.
- `restate_query_snapshot_max_age_seconds`: how long ago the oldest of them was taken, or 0.

Each partition-store database also reports `restate_rocksdb_num_snapshots` and
`restate_rocksdb_snapshot_max_age_seconds`, which count every snapshot, the node's own included, as
`db="db"`, or as `db="db-<partition>"` in the multi-db layout. Other databases don't report them.
When the oldest query snapshot is as old as the oldest snapshot of the node's partition stores, a
query read holds it; in the multi-db layout, that database's `db` label names the partition.

### SQL diagnostics

The session parses SQL once with DataFusion's PostgreSQL dialect. A copy of that AST is visited
to replace literal values (including strings, numbers, booleans, nulls, and placeholders) with `?`.
The original AST is used for planning. The formatted diagnostic copy is stored as a `ReString` in
`QueryMetadata.redacted_sql` and used by the execution and stream-failure logs.

This is literal redaction, not identifier anonymization: table/column names, aliases, and type
parameters such as `VARCHAR(123)` remain visible. Parser formatting discards comments and normalizes
whitespace. The diagnostic SQL is not intended to be executable. Non-query statements and query
forms with unsupported string-bearing clauses use `[SQL omitted]`; EXPLAIN retains its inner
query shape but omits its options. A tokenization check of the formatted copy catches string literals
in AST fields that the value visitor does not cover, such as wildcard ILIKE patterns and ENUM labels;
those queries are omitted. Parsing failures produce no SQL log and never fall back to raw SQL.

The HTTP/gRPC and snapshot-server stream writers retain query metadata instead of the original SQL.
Their failure logs omit error text, which can itself contain literal values; the original errors
are still returned to the caller. This does not redact arbitrary DataFusion plan/debug output or
node warnings.

### Available tables

**Partitioned tables** (data distributed across partitions by partition key):
- `sys_invocation_status` - Invocation metadata and status
- `sys_invocation_state` - Runtime invocation state (retry info, in-flight status); served by the partition leader
- `sys_scheduler` - Per-VQueue scheduler state (inbox depth, head entry, next runnable time); served by the partition leader
- `sys_user_limits` - Concurrency limit counters per scope/key hierarchy level; served by the partition leader
- `sys_locks` - Virtual object/workflow lock status (replaces the removed `sys_keyed_service_status`)
- `state` - User state key-value pairs
- `sys_journal` - Journal entries
- `sys_journal_events` - Decoded journal events
- `sys_inbox` - Pending invocations in inbox
- `sys_promise` - Workflow promises
- `sys_vqueue_meta` - VQueue metadata (active/paused flags, service, scope, statistics)
- `sys_vqueue_entry_status` - Per-entry VQueue stage and processing status
- `sys_vqueues` - VQueue entries with stage and processing status

**Non-partitioned tables** (cluster-wide metadata):
- `sys_deployment` - Registered deployments
- `sys_service` - Registered services
- `sys_service_deployment` - Deployments that new invocations of each service are routed to, without a deployment tag and with each tag
- `sys_rules` - Concurrency limit rules
- `nodes` - Cluster nodes
- `partitions` - Partition metadata
- `partition_replica_set` - Partition replica distribution
- `partition_state` - Partition processor states
- `logs` - Bifrost logs

**Node fan-out tables** (each node contributes its local rows):
- `loglet_workers` - Log-server loglet worker state
- `bifrost_read_streams` - Active Bifrost read streams
- `config` - Effective node configuration (disabled with `disable-config-sql-table`)

**Views**:
- `sys_invocation` - Joins `sys_invocation_status` and `sys_invocation_state` with computed status
- `logs_tail_segments` - Latest segment of each log from `logs`

## Query Path: `invocation_status` Example

Let's trace a query like:
```sql
SELECT * FROM sys_invocation_status WHERE id = 'inv_1abc...'
```

### 1. SQL Parsing and Planning

The `RestateQuerySession::execute` method handles SQL execution after catalog construction:

```rust
let statement = state.sql_to_statement(sql, &Dialect::PostgreSQL)?;
let plan = state.statement_to_plan(statement).await?;
let df = self.ctx.execute_logical_plan(plan).await?;
let task_ctx = Arc::new(df.task_ctx());
let physical_plan = df.create_physical_plan().await?;
execute_stream(physical_plan, task_ctx)
```

### 2. Partition Key Extraction

Before scanning, we extract partition keys from the WHERE clause to enable partition pruning. The `FirstMatchingPartitionKeyExtractor` in `partition_filter.rs` tries multiple extraction strategies:

For `sys_invocation_status`, we can extract partition keys from:
- `partition_key` column directly
- `target_service_key` column (hashed to partition key)
- `id` column (invocation ID contains partition key)

If partition keys are extracted, we only scan those specific partitions rather than all partitions.

### 3. Physical Partition to Logical Partition Mapping

Physical partitions (Restate partitions) are mapped to logical partitions (DataFusion execution partitions) by `physical_partitions_to_logical` in `table_providers.rs`. If fewer partitions than `target_partitions`, they map 1:1. Otherwise, physical partitions are round-robined across logical partitions.

If multiple ids are provided via `IN` lists, each partition key becomes its own "physical partition" with a single-key range, enabling efficient multi-point-reads.

### 4. Partition Location Decision

For each partition, `RemotePartitionsScanner::scan_partition` decides whether to scan locally or remotely:

```rust
match self.manager.get_partition_target_node(partition_id)? {
    PartitionLocation::Local => {
        // Use LocalPartitionsScanner directly
        scanner.scan_partition(...)
    }
    PartitionLocation::Remote { node_id } => {
        // Use remote_scan_as_datafusion_stream
        remote_scan_as_datafusion_stream(...)
    }
}
```

### 5a. Local Scan Path

When the partition is local, `LocalPartitionsScanner` coordinates the scan:

1. Get `PartitionStore` from `PartitionStoreManager`
2. Call the table's `ScanLocalPartition::scan` implementation, which reads the partition's `ReadSnapshot`
3. Deserialize rows, build Arrow record batches
4. Send batches back via channel to DataFusion

The scan and deserialization happen on background storage threads to avoid blocking the tokio runtime (see [IO Thread Execution](#io-thread-execution) below).

### 5b. Remote Scan Path

When the partition is remote, `remote_scan_as_datafusion_stream` manages the RPC protocol:

1. **Open scanner**:
   - Establish connection to target node
   - Send `RemoteQueryScannerOpen` RPC with stable source identity, schema, range, predicate, batch size
   - Receive `ScannerId` back

2. **Stream batches**:
   - Client sends `RemoteQueryScannerNext` with optional updated predicate
   - Server's `ScannerTask`:
     - Pulls batch from local scanner stream
     - Applies post-scan filter (predicate evaluation)
     - Encodes batch to Arrow IPC format
     - Sends back via RPC
   - Client decodes batch and yields to DataFusion

3. **Cleanup**:
   - Scanner auto-closes on drop (sends `RemoteQueryScannerClose`)
   - Server-side scanner has 60-second inactivity timeout
   - Monitors peer health - disposes scanner if peer dies

### 6. Filter Application

Filters are applied at multiple points:

1. **Partition pruning** (before scan): Extract partition keys from predicates to avoid scanning irrelevant partitions
2. **Post-scan filtering** (remote scanner only): Applied by `ScannerTask` after deserialization but before sending over network
3. **DataFusion FilterExec** (if needed): Applied by DataFusion after receiving batches

## Optimizations

### Partition Pruning

Queries with `id = '...'`, `target_service_key = '...'`, or `partition_key = N` predicates skip irrelevant partitions entirely.

**Multi-point reads** with `IN` lists create single-key ranges per partition key:
```sql
SELECT * FROM sys_invocation_status WHERE id IN ('inv_1...', 'inv_2...', 'inv_3...')
```

This translates to individual RocksDB point lookups rather than scans, which is extremely efficient.

### Efficient Two-Query Pattern

For UI/CLI listing scenarios:

1. First query: Get IDs with minimal columns (timestamps, status)
   ```sql
   SELECT id, modified_at FROM sys_invocation_status ORDER BY modified_at DESC LIMIT 100
   ```

2. Second query: Get full details for selected IDs
   ```sql
   SELECT * FROM sys_invocation_status WHERE id IN ('inv_1...', 'inv_2...', ...)
   ```

The second query uses multi-point reads - each ID resolves to a single partition key, and we seek directly to that key in RocksDB. No scanning of unneeded rows.

This pattern trades consistency (data can change between queries) for performance, avoiding expensive materialization of all columns for rows that don't meet the filter.

### Dynamic Filter Pushdown

DataFusion's dynamic filter pushdown feature tightens predicates during execution. This is powerful for top-k queries:

```sql
SELECT * FROM sys_invocation_status ORDER BY modified_at DESC LIMIT 10
```

As the top-k operator accumulates results, it updates the minimum `modified_at` threshold. This updated predicate propagates to the remote scanner (via `next_predicate` in the RPC protocol), which applies it to subsequent batches.

**Result**: After the first few batches, very few rows pass the filter and need to be sent over the network.

### IO Thread Execution

RocksDB iteration and protobuf deserialization happen on background storage threads, not the tokio runtime. This prevents blocking async tasks.

The mechanism works as follows:
1. Each table implements the `ScanLocalPartition` trait, defining a `scan` method
2. These implementations read the partition's `ReadSnapshot` (e.g., `Rows::read::<PromiseTable>(snapshot, ...)`)
3. The snapshot reads run on a `QueryIoExecutor` (`restate-partition-store`), a dedicated pool of storage threads for query IO
4. Batches are sent back to tokio-land via channels, with scheduling overhead only at batch boundaries

## Current Limitations and Future Improvements

### Main Bottleneck: `invocation_status` Deserialization

The `sys_invocation_status` table is the primary performance bottleneck. This table is critical because:
- It powers `restate inv ls` and the UI invocations page
- It may contain millions of rows in production systems, although almost all are in 'completed' status which is often skipped.
- Unlike most other tables, we regularly need full scans across all partitions instead of looking up a particular ID or key

Other tables don't have the same problem:
- **Journal**: Always queried for a single invocation ID, so only a handful of rows
- **State**: Values aren't proto-encoded; the state value is simply raw bytes in RocksDB passed directly to the DF batch

For `invocation_status`, we've implemented lazy deserialization via the `v1::lazy` module in `restate-types/src/protobuf_types.rs`. This defers deserialization of nested fields and UTF-8 validation until the field is actually accessed. Most other tables still use standard prost deserialization since their access patterns don't require optimization.

Even with lazy deserialization, significant bottlenecks remain:

1. **Must read entire top-level message**: Even to access one field, we parse all top-level varints, as this is the only way to see what fields are present. Only nested messages are kept serialized until accessed.

2. **No filter-before-deserialize**: All filtering happens after full row materialization. We cannot skip rows based on status or timestamp without first deserializing.

3. **Expensive fields**: Some fields require additional work:
   - Nested proto messages that must be fully deserialized when accessed, and if the filters use them, then this happens on every row. For example, the `target_service_name` comes from a nested message with 4 fields.
   - Formatting - what we put in the row isn't always what comes out of the scan. For example, invocation IDs are always formatted to a string, an expensive base62 operation which happens on every row.

### Potential Improvements

**Near-term (with current proto format)**:

- Read specific fields before full deserialization if they appear early in the proto stream
- Deliberately write filterable fields (status, timestamps) early in the proto encoding
- Add separate metadata that's quick to read for filtering decisions

**Longer-term (new serialization format)**:

A format like FlatBuffers would allow:
- Reading individual fields, even deeply nested ones, with near-zero CPU cost
- Filtering before materializing the full row
- Significant reduction in deserialization overhead

**Challenge**: DataFusion filters are opaque functions that operate on complete Arrow batches. Supporting pre-deserialization filtering would require parsing DataFusion expressions to extract simple comparisons (status equality, timestamp comparisons) and checking them individually before full materialization.

### Lack of Indices

The partition stores have no secondary indices or pre-computed aggregates. Many common queries require full scans when they could be answered directly from maintained state:

- **Counts by status**: `SELECT status, COUNT(*) FROM sys_invocation_status GROUP BY status` requires scanning all rows, but we could maintain per-status counters
- **Total state size**: Calculating total state bytes requires scanning all state entries
- **Non-completed invocations**: Listing or counting active invocations requires scanning all invocations. If the RocksDB key space separated invocations by status, we could efficiently scan only non-completed ones

### Aggregation Optimization

Currently, aggregations like:
```sql
SELECT status, COUNT(*) FROM sys_invocation_status GROUP BY status
```

Send all matching rows back to the admin node, even though counting could happen per-partition.

**Future optimization**: Partition the execution plan by node, send partial plans to workers, aggregate locally, then combine results. This would require:
- Encoding per-node execution plans to protobuf
- Distributing plans over the network
- Executing locally and returning partial results
- Cross-partition accumulation on the coordinator

This is significantly more complex than the current architecture (which only pushes filters, not operators).

### Remote Scanner Bottleneck

The remote scanner pulls one batch at a time with no pipelining. For queries that don't benefit from dynamic filter pushdown, this can be slow.

Potential improvements:
- Larger batch sizes (we have 128 which is pretty small, but this was set partly to keep memory usage down)
- Coalesce batches in the server, split them up again in the client
