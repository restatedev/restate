# Release Notes: `partition_id` in `sys_most_active_targets`

## New Feature

### What Changed

The experimental `sys_most_active_targets` table (enabled with `experimental-enable-most-active-targets-table`) has a new `partition_id` column, right after `partition_key`.

### Why This Matters

You can see which partition a hot key is in, and join with `partitions` or `partition_state`, without working out key ranges.

```sql
SELECT partition_id, partition_key, service_name, service_key, partition_action_share
FROM sys_most_active_targets ORDER BY partition_action_share DESC LIMIT 10;
```

### Impact on Users

- `SELECT *` on `sys_most_active_targets` returns one more column.
- During a rolling upgrade, queries on the table can fail on partitions served by older nodes.
