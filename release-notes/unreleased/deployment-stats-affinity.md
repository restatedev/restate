# `sys_deployment_stats` also counts invocations with a deployment affinity

## Behavioral Change

### What Changed

`sys_deployment_stats` now also counts invocations that aren't pinned to a deployment yet but have a
[deployment affinity](deployment-affinity.md) to it. The new `assignment` column tells them apart:

- `pinned`: the invocation is pinned to the deployment, as counted before.
- `affinity`: the invocation isn't pinned yet, but asked to run on the deployment.

Each invocation counts once. When it gets pinned, it moves from `affinity` to `pinned`.

### Why This Matters

A deployment with no pinned invocations can still be needed by invocations that wait to start on it.
You can now see both in one query:

```sql
SELECT assignment, SUM(num_entries) FROM sys_deployment_stats
WHERE deployment_id = 'dp_...' AND stage != 'finished'
GROUP BY assignment
```

### Impact on Users

This only affects you if you set `experimental-enable-indexes`, which `sys_deployment_stats` requires.

- After the upgrade, each partition builds the new counts in the background. Until they are complete,
  queries on `sys_deployment_stats` fail, and the `query_engine.stats_tables` field of the admin API's
  `/version` response can read `false`.
- During a rolling upgrade, queries on `sys_deployment_stats` can also fail until every node is
  upgraded, because nodes of different versions don't mix their counts.
- Queries that sum `num_entries` per deployment now include invocations with an affinity.

### Migration Guidance

To count only pinned invocations, as before, add `assignment = 'pinned'` to your query. To follow the
background build, query `restate.cluster.registry` for the definition `deployment_stats/2`.
