# Release Notes: Distributed Query Engine V2 (Experimental)

## New Feature (Experimental)

**Status:** shipped in v1.8.2, always available but not the default, and deliberately not announced in the v1.8.2 release notes. We will announce it once it has been tested more. The text below was written for v1.8.2: "v1.8.2" is the minimum version the engine needs, not the release that announces it. With [indexes](5851-experimental-indexes-and-statistics.md), V2 reads pages of the newest invocations from the indexes.

### What Changed

Restate ships a second SQL query engine, V2, next to the default one, V1. V2 runs the parts of a query that read partition data on the nodes that own those partitions, instead of pulling every row to the receiving node first, and reads scopes, objects, queues and locks named in a query directly. Every node runs both engines, and V1 stays the default.

- Select the engine per request with the `X-Restate-Query-Engine: v1|v2` header on the admin `/query` API (the response carries the engine that served the query and a `Server-Timing` header), or with `restate sql --engine v2` and `restatectl sql --engine v2`.
- `experimental-enable-query-engine-v2-default = true` makes V2 the default for the admin API, the CLIs and the UI. When upgrading later, unset it first, upgrade every node, then set it again.
- `experimental-enable-query-operator-tables = true` lets requests with `X-Restate-Query-Level: operator` query the `restate.cluster` tables, in both engines.
- `[admin.query-engine] batch-compression` (`none`, `lz4` or `zstd`) compresses the rows V2 sends between nodes.
- `[admin.query-engine]` also has emergency switches for V2's reads: `disable-index-reads`, `disable-key-pinned-scans`, `disable-dynamic-filters`, `disable-sorted-index-fetches` and `max-index-read-share`.

Limitations: V2 needs every participating node on v1.8.2 (older nodes reject its tasks), has no `sys_inbox` and serves only some `cluster` tables, and doesn't bound the size of a batch yet, so queries over very large rows can fail on `networking.message-size-limit`. V2's `partition_state` asks every worker and adds a last `report` column; only `reported` rows have processor values.

The V2 engine's indented `EXPLAIN` and `EXPLAIN ANALYZE` output summarizes large literal `IN` lists (count, distinct count, NULLs, a sample). Use `EXPLAIN VERBOSE` for the full values.

```shell
restate sql --engine v2 "SELECT effective_status, COUNT(*) FROM sys_invocation_status GROUP BY effective_status"
```

### Also Mention Elsewhere in the Release Notes

These lines were removed from other parts of the v1.8.2 notes together with the section above:

- **Observability:** `restate_query_tasks`, `restate_query_task_max_age_seconds`, `restate_query_task_max_busy_seconds`, `restate_query_task_requests` and `restate_query_tasks_reaped_total` cover V2's tasks.
- **Restate UI** (1.1.14 and newer), Labs: pick the SQL query engine.
- **During a rolling upgrade:** query engine V2 needs every node on v1.8.2.
- **SQL function changes (DataFusion 56):** they apply to both query engines.
