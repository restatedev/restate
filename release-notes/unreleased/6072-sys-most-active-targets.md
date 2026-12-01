# Release Notes for PR #6072: Find the busiest keys with `sys_most_active_targets`

## New Feature

### What Changed
A new, experimental SQL table, `sys_most_active_targets`, shows the most active services and
keys of every partition in the last completed one-minute window: those behind the 25 partition keys with the
most activity, up to 4 per partition key. Partition keys with less than 1% of their partition's
activity are left out, so a partition without a busy key shows nothing. Virtual objects and workflows with the same key, and
everything in the same scope, share a partition key.

Each row has:

- `actions`: the activity of that service and key, counted in journal entries.
- `partition_share`: its share of the partition's activity, from 0 to 1.
- `partition_key_share`: the share of its whole partition key, from 0 to 1. Only up to 4
  services and keys of a partition key are shown, so their shares can add up to less.
- `window_start` and `window_end`: the window the counts belong to.

Calls to services without a key or scope are left out: each of them gets a partition key of its
own, so they can't make a key busy. They still count towards the partition's activity.

Counts and shares are lower bounds: when a partition is very busy, they can be lower than the actual
activity, but never higher.

### Why This Matters
When a partition is overloaded, this tells you whether a single object, workflow or scope is
responsible. A key with a large share of its partition is a hot key: moving partitions around
won't help, and spreading its work across more keys will. A busy partition without a dominant
key just has a lot of traffic.

For example, the services and keys with the largest share of their partition:

```sql
SELECT partition_key, scope, service_name, service_key, actions, partition_share
FROM sys_most_active_targets
ORDER BY partition_share DESC
LIMIT 10;
```

### Impact on Users
- The table's columns may still change, so it is only shown when
  `experimental-enable-most-active-targets-table` is enabled. It is answered by each partition's
  leader, and is empty until a leader has completed its first one-minute window.
- Tracking costs each partition leader about 150 KiB of memory, and up to a few hundred KiB on
  very busy partitions.

### Migration Guidance
None.
