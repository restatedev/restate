# Release Notes for PR #6113: Metrics for running queries and their tasks

## New Feature

### What Changed

Each node now exports metrics for the SQL queries it coordinates, that is the
queries it receives, in either query engine:

| Metric | Meaning |
|---|---|
| `restate_query_running` | Queries that started and haven't finished: planning, executing, or waiting for their client to read the results |
| `restate_query_running_max_age_seconds` | How long the oldest of them has been running, or 0 |
| `restate_query_duration_seconds` | How long finished queries ran, by `status`: `completed`, `failed` or `cancelled`. A summary, with quantiles, `_sum` and `_count` |

Each node also reports the tasks it runs for queries on the experimental query
engine V2, its own queries' and other nodes':

| Metric | Meaning |
|---|---|
| `restate_query_tasks` | Installed tasks, by `state`: `busy` serving a request, or `idle` |
| `restate_query_task_max_age_seconds` | How long ago the oldest task was installed, or 0 |
| `restate_query_task_max_busy_seconds` | The longest any task has been serving requests without a pause, or 0 |
| `restate_query_task_requests` | Requests the node's tasks serve now, including those of tasks already closed |
| `restate_query_tasks_reaped_total` | Tasks closed because nothing used them for 5 minutes |

The task metrics stay at 0 unless queries run on V2.

### Why This Matters

A query that never finishes keeps reading from the partition stores, and the
storage snapshots it holds keep compactions from reclaiming space. Alert on
`restate_query_running_max_age_seconds` to catch such queries, and on
`restate_query_task_max_busy_seconds` for V2 tasks stuck serving a request,
which are never closed for being idle. A growing
`restate_query_tasks_reaped_total` means that queries end without closing their
tasks.

### Impact on Users

- No configuration is needed.
- `restate_query_running` and `restate_query_running_max_age_seconds` are
  computed when the metrics endpoint is scraped. The task metrics are updated
  every 10 seconds.
- A query runs until its client has read all of its results, so a slow client,
  such as a large export, makes a query look old.
- The queries that Restate runs itself count too.
- SQL that doesn't parse counts as a `failed` query in
  `restate_query_duration_seconds`, but never as running.

### Migration Guidance

None.
