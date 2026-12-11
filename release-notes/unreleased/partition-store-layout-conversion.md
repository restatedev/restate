# Switch the partition-store layout of existing nodes

## Behavioral Change

### What Changed

`worker.use-multi-db-layout` now applies to existing nodes, not only to new ones. On restart, a node converts its partition stores to the configured layout: `true` gives each partition its own database, and `false` keeps all partitions in one shared database. Leave the option unset to keep the layout a node already has. New nodes start with a shared database.

### Why This Matters

Until now, the option took effect only when a node started with an empty data directory, so changing the layout meant wiping the node and letting it rebuild its data. Now a restart is enough, in either direction, and no data is copied.

### Impact on Users

- Nodes that don't set the option keep working as before.
- A node that sets the option to a layout it doesn't use yet converts on its first restart after the upgrade. Earlier versions silently ignored such a setting on existing nodes, so check your configuration before upgrading.
- Conversion runs before the node starts serving, so that startup takes a little longer. It hard-links the existing data files instead of copying them: it needs only a little free space, but all partition databases must be on one file system that supports hard links.
- If conversion is interrupted, by a crash or a shutdown, the next start finishes or rolls it back. Startup logs report how long the conversion took and how much data it reused.
- `restate-doctor snapshot` now ties its cache directory to one cluster, and to one running process at a time. Use a separate `--cache-dir` for each cluster and each concurrent run.

### Migration Guidance

To change a node's layout, set `worker.use-multi-db-layout` to `true` or `false` and restart it. In a cluster, restart one node at a time. To keep the current layout, leave the option unset.
