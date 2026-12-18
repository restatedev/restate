# Release Notes: Arrival and completion counters per scope

## New Feature

### What Changed

A new experimental `sys_scope_counters` table counts, for each scope, the invocations and state mutations that arrived and those that ended, split by limit key, service, handler and entry kind. Its count columns are `num_admitted_total`, `num_succeeded_total`, `num_failed_total`, `num_killed_total` and `num_cancelled_total`.

- An invocation counts as admitted once, when it is accepted, also if it is scheduled for later. Retries, suspensions, pauses and leader changes don't count it again.
- It counts once more when it ends, by outcome. Purging it afterwards changes nothing.
- Unscoped invocations are not counted.

The counts never decrease. They are kept across restarts, leader changes and snapshots, and don't shrink when finished invocations are cleaned up, so an arrival or completion rate is the difference between two reads divided by the time between them:

```sql
SELECT scope, SUM(num_admitted_total) AS admitted,
       SUM(num_succeeded_total + num_failed_total + num_killed_total + num_cancelled_total) AS ended
FROM sys_scope_counters GROUP BY scope;
```

### Why This Matters

`sys_scope_stats` shows how many entries of a scope are in each state right now. It can't tell how many arrived or completed over time: entries leave it when they are cleaned up. The counters answer "how fast is work arriving and finishing in this scope?" without adding scopes as metric labels.

### Impact on Users

- Counting is off by default. Enable it with `experimental-enable-scope-counters` once every node runs v1.9.0 or newer. From v1.9.0 on, partitions start counting by default once all workers run it.
- Each partition starts counting from zero when it enables the counters. Invocations that were already in the partition can end without having been counted as admitted, so completions can briefly exceed arrivals.
- Once a partition counts, it can't be downgraded below v1.9.0.
- While a partition changes leader, a read can briefly return lower counts than the previous one. When computing rates, treat a decrease as no change.
