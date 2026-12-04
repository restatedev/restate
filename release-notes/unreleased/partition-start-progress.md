# Release Notes: Progress of starting a partition

## New Feature

### What Changed

A node that starts a partition processor now tells how far it is. Until now, such a replica
showed as `starting` and nothing else, whether it was downloading a large snapshot, waiting to
try again after a failure, or about to be ready.

The `partition_state` table has new columns for the replicas that are starting:

| Column | Content |
|---|---|
| `start_phase` | `waiting_to_retry`, `opening_store`, `downloading_snapshot`, `importing_snapshot`, `migrating_store` or `starting_processor` |
| `start_phase_since` | When that phase began |
| `start_failures` | How often the processor failed in a row |
| `start_last_error` | Why it failed the last time |
| `start_snapshot_id` | The snapshot that is downloaded or imported |
| `start_snapshot_origin` | `repository`, or `restore_source` for the repository of the cluster that this one was restored from |
| `start_snapshot_bytes` | The size of that snapshot |
| `start_snapshot_downloaded_bytes` | How much of it has arrived |

They are NULL once the processor replays or follows its log. From then on, `replay_status` and
`target_tail_lsn` tell how far it is, as before.

The `partitions` table has the new columns `restore_id`, `restore_source` and
`restore_snapshot_id` for the partitions of a cluster that was restored from partition snapshots.

A snapshot download also logs its size when it starts, its duration and rate when it is done,
and, at debug level, how far it is every 10 seconds.

`restatectl --preview` shows all of it, in `status`, `partitions list --replicas` and the live
dashboard:

- A starting replica says what its node does, for example
  `downloading snapshot 41% of 2.9 GiB, 20s left` or `waiting to retry (failed 3×)`.
- A replica that keeps failing to start is a finding with the reason, and so is a download that
  has received nothing for a minute.
- While a cluster is restored from partition snapshots, a restore section shows how many
  partitions are waiting, downloading, replaying, serving, and independent of the repository
  they were restored from, and what to do next. A partition without a leader shows as
  `restoring`, not as unavailable, as long as none of its replicas fails to start.

### Impact on Users

The `start_*` columns exist in the experimental query engine V2 only, because the node that
starts the processor is the only one that knows their values. Select the engine to query them:

```
restatectl sql --engine v2 "SELECT partition_id, plain_node_id, start_phase, \
    start_snapshot_downloaded_bytes, start_snapshot_bytes FROM partition_state \
    WHERE start_failures IS NOT NULL"
```

The default engine fails such a query with an unknown column. Existing queries are not affected.

Replicas that keep failing to start are the rows with `start_failures > 0`.
