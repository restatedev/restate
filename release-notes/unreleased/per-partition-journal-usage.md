# Release Notes: Journal entries and bytes per partition

## New Feature

### What Changed

Partition leaders emit two new counters, labelled with `partition`:

- `restate_usage_leader_partition_journal_entry_count_total`: journal entries processed by the partition's leader.
- `restate_usage_leader_partition_journal_entry_bytes_total`: bytes of those entries.

They count the same entries as `restate_usage_leader_journal_entry_count_total` and `restate_usage_leader_journal_entry_bytes_total`, summed over entry types.

### Why This Matters

A partition can be overloaded by many small entries, which load its processor thread, or by a few large ones, which load the log, flushes and compaction on the leader's and the followers' nodes. The existing counters split usage by entry type but not by partition, so neither kind of load could be traced to a partition. With the two counters, the entry rate and the byte rate of each partition can be watched side by side:

```promql
sum by (partition) (rate(restate_usage_leader_partition_journal_entry_count_total[5m]))
sum by (partition) (rate(restate_usage_leader_partition_journal_entry_bytes_total[5m]))
```

### Impact on Users

- Each node exports two series per partition it has led since it started. A node that loses leadership keeps exporting the series of that partition with an unchanging value, so sum the rates over all nodes, as above.
