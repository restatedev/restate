# Release Notes: Restore a cluster from partition snapshots

## New Feature

### What Changed

A new cluster can be provisioned from the partition snapshots of another cluster:

```
restatectl provision --restore-from <snapshot repository URL> --source-features <features|none>
```

The new cluster gets the partitions found in the snapshot repository. Each partition starts from
its newest snapshot. The registered deployments, subscriptions and rules come back from the
snapshots. Before it provisions anything, `restatectl` shows the snapshot that each partition
starts from and asks for confirmation.

### Why This Matters

Until now, a cluster that lost its metadata store or its logs could not be brought back, even if
snapshots of all partitions existed. This is a way to recover from such a disaster, and to create
a copy of a cluster from its snapshots.

### Impact on Users

Existing clusters are not affected.

A restored cluster does not continue exactly where the other cluster stopped. Snapshots of
different partitions are taken at different times, and everything after a partition's snapshot is
missing:

- Invocations and state changes after a partition's snapshot are lost.
- Messages between partitions that were under way are lost. An invocation that waits for the
  response to such a message does not complete.
- A handler can run twice for one call. If the caller's partition was snapshotted before the
  call and the callee's partition after it, the caller makes the call again when it continues.
  The response of the first run is dropped, with a warning in the node's log, unless the caller
  has made the call again by then.
- Requests from Kafka subscriptions and the ingestion API that the other cluster had consumed
  after a partition's snapshot are not consumed again.
- Callers that waited for a response from the other cluster get none. Timers that are due fire
  right away.
- The handlers' input and output JSON schemas are missing until the deployments are registered
  again.

### How to restore a cluster

1. Start the nodes of the new cluster with empty data directories. Set
   `worker.snapshots.destination` to a snapshot repository that no other cluster writes to. It
   must differ from the repository to restore from. The nodes read that repository with the
   object store options of `worker.snapshots`.
2. Run `restatectl provision --restore-from <url> --source-features <features>` against one of
   the nodes. `--source-features` takes the cluster features of the other cluster, or `none`.
   `restatectl metadata get --key nodes_config` shows them as `features` while that cluster
   runs. Snapshots do not record them, and the new
   cluster needs the same ones to route requests to the same partitions.
3. Wait until all partitions have a leader. Then create a snapshot of every partition with
   `restatectl snapshots create-snapshot`. Once every partition has a snapshot in the new repository, the
   cluster no longer reads from the repository it was restored from.

`restatectl --preview status` shows how far the restore is: which partitions still download
their snapshot, which have a leader, which replicas fail to start and why, and when it is time
to create the snapshots of step 3. The same can be queried, see the release note about the
progress of starting a partition.

Keep in mind:

- The restored cluster continues the invocations in the snapshots. It calls the registered
  deployments and consumes from the Kafka subscriptions of the other cluster. If the restored
  cluster is a copy for testing, isolate it from them.
- All nodes of the restored cluster must run a Restate version with this feature.
- Do not register deployments before all partitions have a leader.
