# Release Notes: New `sys_most_active_partition_keys` table

## New Feature

### What Changed

A new experimental table, `sys_most_active_partition_keys`, shows the busiest partition keys of every partition in the last one-minute window, without breaking each one down by service and key. It's enabled by the same option as `sys_most_active_targets`, `experimental-enable-most-active-targets-table`.

It has one row per partition key: `partition_key`, `partition_id`, `num_actions`, `partition_action_share`, `window_start` and `window_end`.

### Why This Matters

It answers "which keys are busiest?" with one row per key, where `sys_most_active_targets` has up to four rows per key.

```sql
SELECT partition_id, partition_key, num_actions, partition_action_share
FROM sys_most_active_partition_keys ORDER BY partition_action_share DESC LIMIT 10;
```

### Impact on Users

During a rolling upgrade, queries on the table can fail on partitions served by older nodes.
