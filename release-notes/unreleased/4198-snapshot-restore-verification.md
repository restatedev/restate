# Release Notes for PR #4198: Verify restored snapshots before a partition starts

## Behavioral Change

### What Changed

A partition restored from a snapshot now has every data file checksum-verified after the import and
before the partition starts. A snapshot with a corrupt data file counts as unusable, like one with
missing files or invalid metadata: the partition falls back to the next older retained snapshot.

### Impact on Users

- Restores take longer, since every restored file is read once in full before the partition
  starts.
- A non-zero `restate.partition_store.snapshots.download.fallback.total` can now also mean that
  the latest snapshot contains corrupt data.

### Migration Guidance

None.
