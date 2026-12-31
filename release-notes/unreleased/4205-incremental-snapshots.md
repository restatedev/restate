# Release Notes for PR #4205: Incremental snapshots

## New Feature (Experimental)

### What Changed

Restate now supports incremental snapshots, which store each SST file once in a shared `ssts/` directory, under a key derived from the file's RocksDB identity and checksums rather than from its whole contents. Files that did not change since an earlier snapshot map to the same key and are not uploaded again.

New configuration options:

```toml
[worker.snapshots]
# Enable incremental snapshots (default: "full")
experimental-snapshot-type = "incremental"

# destination, frequency settings as usual
```

### Why This Matters

Incremental snapshots provide significant cost savings for deployments with frequent snapshotting:

- **Reduced upload costs**: Only new or changed SST files are uploaded; unchanged files are skipped
- **Reduced storage costs**: Identical SST files are stored once regardless of how many snapshots reference them
- **Works with retention**: When combined with `num-retained`, old snapshots can be pruned while shared SSTs remain available to newer snapshots

### Bucket Layout Change

When `experimental-snapshot-type = "incremental"` is enabled, the object store layout changes:

| Mode        | SST file location                                             |
| ----------- | ------------------------------------------------------------- |
| Full        | `<partition_id>/<lsn>_<snapshot_id>/<filename>.sst`           |
| Incremental | `<partition_id>/ssts/<sst_key>.sst` (shared across snapshots) |

The snapshot metadata file (`metadata.json`) now includes a `file_keys` field that maps original filenames to their repository keys, enabling the repository to locate files during restore.

### Impact on Users

- **Existing deployments**: No change unless you enable `experimental-snapshot-type = "incremental"`
- **New deployments**: Opt-in feature, defaults to `full` mode
- **Enabling incremental**: Safe once every node runs this version (see Migration Guidance below); existing full snapshots continue to work
- **Mixed modes**: The repository supports both full and incremental snapshots coexisting
- **Downgrades become unsafe**: see below
- **Corrupted shared SSTs**: deduplication reuses an existing object in `ssts/` when its size matches. Restore verifies checksums and falls back to an older retained snapshot if an object is corrupt, but if a shared SST is corrupted in place without changing its size, delete the corrupted object from `ssts/` (or temporarily switch to `full`) so subsequent snapshots upload a fresh copy instead of reusing it.
- **New `check-interval` option**: `worker.snapshots.check-interval` sets how often snapshot triggers are checked. The default, `1s`, keeps the current behavior; setting it also removes the 30 to 60 second delay before the first check after startup.

### Downgrade Caveat

Incremental snapshots are marked with a new snapshot format version. A node running a version
without incremental support refuses to restore from an incremental snapshot with an
unrecognised snapshot format error, rather than failing later on missing files. Full
snapshots keep the existing format, so older nodes can still restore from them.

Once a partition has published its first incremental snapshot, do not downgrade the cluster below
this version and expect restores from that snapshot to work. If you need to downgrade, first set
`experimental-snapshot-type = "full"`, then wait until every incremental snapshot has aged out of
`num-retained` before rolling back. In full mode a snapshot is taken even when the partition has
applied nothing since its last one, so with an interval trigger idle partitions age out on their
own; with only a record-count trigger, take a manual snapshot of each idle partition
`num-retained` times. Evicting an incremental snapshot deletes its shared SSTs that no retained snapshot uses, in
either mode, but full mode doesn't sweep: objects left in `ssts/` by failed incremental uploads
stay. Once no node runs in incremental mode and a partition's incremental snapshots have aged
out, everything left in its `ssts/` directory is unused and can be deleted.

`experimental-snapshot-type` takes effect after a restart.

### Migration Guidance

- **Enabling**: First upgrade every node in the cluster to this version, then add
  `experimental-snapshot-type = "incremental"` to your configuration. Do not enable it during a
  rolling upgrade: a node on an older version cannot restore from incremental snapshots, and
  retaining more snapshots does not help because new snapshots can rotate older full ones out
  before the upgrade finishes.
- **Reverting to full**: Set `experimental-snapshot-type = "full"`; new snapshots will use full mode, existing incremental snapshots remain readable
- **Cleanup coordination**: When using incremental mode with `num-retained`, SST cleanup is coordinated to ensure shared files are only deleted when no retained snapshot references them

### Related Issues

- [#4205](https://github.com/restatedev/restate/issues/4205): Incremental snapshots (tracking issue)
- [#4198](https://github.com/restatedev/restate/pull/4198): Add incremental snapshot support
- [#3942](https://github.com/restatedev/restate/pull/3942): Snapshot retention (companion feature)
