# Partition features table and snapshot feature check

## New Feature

### What Changed

The new `partition_features` table lists the features of each partition, one row per feature:

- the partition (state machine) features and partition-store features enabled on each replica,
  with the oldest Restate version that can run the replica with the feature
  (`min_required_version`), and for partition-store features the version that enabled it;
- the partition and partition-store features of each partition's latest snapshot, with the
  snapshot's ID and LSN.

`kind` is `partition` or `storage`, and `source` is `replica` or `snapshot`. For example, to
see which Restate versions the features of partition 0's replicas need, which limits downgrades:

```sql
SELECT plain_node_id, kind, feature, min_required_version
FROM partition_features
WHERE source = 'replica' AND partition_id = 0
```

`restatectl snapshots check-features <FEATURE>...` checks that the latest snapshot of every
partition has the given partition features. It lists the partitions whose latest snapshot lacks
one of them, or for which no worker node reports a latest snapshot, and fails if there are any. It
needs a snapshot repository.

The `enabled_features` and `enabled_storage_features` columns of `partition_state` are deprecated
in favor of `partition_features` and will be removed in v1.9.0.

### Impact on Users

A release that requires a partition feature restores a partition that lacks it from its latest
snapshot with the feature. Its release notes name the features to check before upgrading to it.

Snapshots taken by servers older than v1.8.2 don't record their features: a partition whose latest
snapshot is such a snapshot has no `snapshot` rows and fails the check. Create new
snapshots with `restatectl snapshots create`.

### Migration Guidance

If you query `partition_state.enabled_features` or `partition_state.enabled_storage_features`,
query `partition_features` instead.
