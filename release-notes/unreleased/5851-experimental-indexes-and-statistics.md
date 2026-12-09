# Release Notes for PRs #5851, #5852: Indexes and Statistics (Experimental)

## New Feature (Experimental)

**Status:** shipped in v1.8.2, off by default and deliberately not announced in the v1.8.2 release notes. We will announce it once it has been tested more. The text below was written for v1.8.2: "v1.8.2" is the minimum version the feature needs, not the release that announces it. Works together with [query engine V2](experimental-query-engine-v2.md).

### What Changed

One experimental option, off by default, turns on per-partition indexes and statistics:

```toml
experimental-enable-indexes = true
```

With it, each partition maintains entry indexes of its invocations and state mutations (by creation hour and service, by stage and status, and by when entries entered their stage), and status gauges counting entries per stage and status by service, deployment, virtual object and scope. Partitions build them right after their vqueues migration has finished, in the background while they keep serving, and keep them up to date with every write.

On the nodes that run queries, the same option makes:

- **Query engine V2 read the indexes** for pages of the newest or oldest invocations or vqueue entries, such as the UI's invocation list, instead of reading every invocation of every partition. Query engine V1 doesn't read the indexes, and other queries read as before.
- **Both query engines serve the statistics tables** `sys_service_stats`, `sys_deployment_stats`, `sys_virtual_object_stats` and `sys_scope_stats`. Their queries fail until the statistics are complete on every partition they read. `sys_service_stats`, `sys_deployment_stats` and `sys_scope_stats` never return a partial total; `sys_virtual_object_stats` can return some rows and then fail. The admin API's `/version` response reports `query_engine.stats_tables: true` once the tables can answer, and `query_engine.default_engine`. Clients must treat a missing `query_engine` as unknown (older servers).

Things to know:

- **Enabling it is one-way for rollback.** It raises the partition's minimum Restate version to v1.8.2 when that worker becomes leader, for every replica of the partition. Turning it off does not lower the minimum. A node on an older version can't open a partition store that ran with it, including one restored from its snapshot.
- At that leader election, the partition also turns on retention for invocations terminated before they started, byte offsets and refined vqueue lifecycle tracking.
- **Turning the option off drops the indexes and counts** when each partition next starts; invocations are never deleted. To stop queries from reading the indexes without dropping them, set `[admin.query-engine] disable-index-reads = true` on the nodes that run queries.

To try it, upgrade every node to v1.8.2, then set the option on every node and restart them.

**Background builds.** Three new options under `[worker.storage]` control how partitions build indexes and statistics from their existing entries:

```toml
[worker.storage]
disable-background-migrations = false        # true pauses the builds
background-migrations-throttling = { rate = "1000/s", capacity = 5000 }   # unset by default
background-migrations-max-slice-entries = 1000
finished-migration-jobs-retention = "24h"    # how long finished builds stay listed
```

By default the background work aims to use about a tenth of a partition's processing time while it is busy and up to half while it is idle, and it doesn't fill RocksDB's block cache.

**Progress.** Two new operator tables show the indexes, statistics and one-time migrations of each replica and the background jobs doing that work:

```sql
-- indexes not yet usable everywhere
SELECT partition_id, plain_node_id, definition, status
FROM restate.cluster.registry WHERE status = 'backfilling';

-- builds in progress, and whether they fail
SELECT partition_id, plain_node_id, name, status, progress_percent, eta, blocked_by, failures, last_error
FROM restate.cluster.migration_jobs WHERE status IN ('pending', 'running', 'waiting');
```

`restatectl --preview partitions migrations` and `restatectl --preview partitions registry` show the same data at a glance.

### Also Mention Elsewhere in the Release Notes

These lines were removed from other parts of the v1.8.2 notes together with the section above:

- **Highlight:** "Experimental indexes, statistics and a distributed query engine. Once you enable `experimental-enable-indexes`, query engine V2 lists the newest invocations without scanning every partition, and both query engines serve per-stage counts in new statistics tables."
- **Vqueue statuses** (breaking change in v1.8.2): the statistics tables, like `sys_vqueues` and `sys_vqueue_entry_status`, no longer show `unknown`; a stage, status or entry kind the server can't recognize shows as NULL.
- **Restate UI** (1.1.14 and newer), Labs: show the statistics tables once the server reports them complete.
- **`restatectl --preview` dashboard** (`-w`): its migrations and registry views.
- **Rolling back:** add `experimental-enable-indexes` to the options that prevent rolling back to a version older than v1.8.2.
- **During a rolling upgrade:** the statistics tables need every node on v1.8.2.
- **Retention for invocations terminated before they started, byte offsets and the refined vqueue lifecycle** turn on by themselves once a partition requires v1.8.2 anyway; indexes are an example of that.

### Related Issues

- PR #5851, PR #5852
