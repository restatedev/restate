# Release Notes: Most active partition keys and changes to `sys_most_active_targets`

## New Feature

### What Changed

These experimental tables are enabled with `experimental-enable-most-active-targets-table`.

- A new `sys_most_active_partition_keys` table shows the busiest partition keys of every partition in the last one-minute window, one row per key: `partition_key`, `partition_id`, `num_actions`, `partition_action_share`, `window_start` and `window_end`.
- `sys_most_active_targets` has a new `partition_id` column, right after `partition_key`.
- `sys_most_active_targets` no longer has the `partition_key_action_share` column. A partition key's share is now the `partition_action_share` of `sys_most_active_partition_keys`.
- `partition_action_share` is rounded down to 4 decimal places in both tables.

### Why This Matters

`sys_most_active_partition_keys` answers "which keys are busiest?" with one row per key, where `sys_most_active_targets` has up to four rows per key. With `partition_id`, you can see which partition a hot key is in, and join with `partitions` or `partition_state`, without working out key ranges.

```sql
SELECT partition_id, partition_key, num_actions, partition_action_share
FROM sys_most_active_partition_keys ORDER BY partition_action_share DESC LIMIT 10;
```

### Impact on Users

- Queries that select `partition_key_action_share` from `sys_most_active_targets` fail. Read the share from `sys_most_active_partition_keys` instead.
- `SELECT *` on `sys_most_active_targets` returns `partition_id` instead of `partition_key_action_share`.
- During a rolling upgrade, queries on both tables can fail on partitions served by older nodes.
