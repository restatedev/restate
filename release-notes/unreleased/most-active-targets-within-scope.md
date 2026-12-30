# Release Notes: Busiest services and keys within a scope in `sys_most_active_targets`

## New Feature

### What Changed

These experimental tables are enabled with `experimental-enable-most-active-targets-table`.

- For a busy scope, `sys_most_active_targets` now also shows up to 16 of its services and keys with the most actions, instead of only 4 sampled ones.
- A new `scope_action_share` column shows each scoped service and key's share of its scope's actions in the window, from 0 to 1. It is NULL for unscoped services.
- Keys longer than 256 bytes are not part of this ranking, but can still appear among the 4 sampled services and keys.

### Why This Matters

All invocations in a scope share one partition key, so the tables could name a busy scope but rarely the object key inside it doing most of the work, such as one object that many handlers read over and over. Now a single query names it:

```sql
SELECT scope, service_name, service_key, num_actions, scope_action_share
FROM sys_most_active_targets
WHERE scope IS NOT NULL
ORDER BY num_actions DESC LIMIT 10;
```

### Impact on Users

- Existing columns keep their meaning. A busy scope can have up to 20 rows instead of 4.
- `SELECT *` on `sys_most_active_targets` returns the new `scope_action_share` column after `partition_action_share`.
- Partition leaders use up to about 210 KiB more memory while scoped services are invoked, plus the names of up to 1,024 services and keys.
- During a rolling upgrade, queries that select `scope_action_share` can fail on partitions served by older nodes.
