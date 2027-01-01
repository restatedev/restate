# Best-effort recovery from existing partition snapshots

## New Feature

### What Changed

Added `restate-doctor recover`, an offline command that prepares a fresh
single-node Restate cluster from existing partition snapshots without a backup
manifest or a surviving source cluster. Recovery can start with an empty
deployment registry, restore the registry from surviving source metadata, or
salvage a cached registry from one snapshot, and can either generate a new
cluster identity or preserve the original identity after old nodes are fenced.

### Why This Matters

When a cluster's nodes or metadata store are lost but its partition snapshot
repository survives, operators previously had no supported tool to bootstrap a
new cluster from those snapshots.

### Impact on Users

- **Emergency salvage only**: partition snapshots are not a consistent
  point-in-time checkpoint. Operators must pass `--accept-data-loss`, isolate
  original nodes, and never attach original data directories to the recovered
  cluster.
- **Read-only source**: the command never modifies source snapshots or source
  metadata and writes into a new output directory and isolated target metadata
  destination.
- **No server or snapshot format changes**: existing clusters and snapshot
  repositories are unaffected. See the
  [recovery guide](../../tools/restate-doctor/README.md) for preparation steps,
  caveats, and expansion instructions.
