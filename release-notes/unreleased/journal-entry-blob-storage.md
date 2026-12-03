# Release Notes: Store large invocation outputs separately (experimental)

## New Feature

### What Changed

A new experimental option stores large invocation outputs (the journal's `Command: Output` entry)
separately from the journal. Small outputs, up to about 50 bytes, and all other journal entries
stay embedded, as storing them separately would cost more than it saves.

### Why This Matters

Large outputs no longer bloat the journal, which is scanned in full far more often than the
output itself is needed.

### Impact on Users

Nothing changes without the option. With it, journals look the same in `sys_journal`.

Large outputs are stored separately only for invocations using virtual queues.
Invocations that have not yet migrated to virtual queues keep their outputs inline.

Once enabled, the option cannot be turned off again, and you cannot roll back to an older Restate
version: outputs written meanwhile can't be read by older versions. This also applies to
partitions restored from snapshots taken with the option enabled.

### Migration Guidance

Enable the option after the whole cluster runs this version, since older versions can't restore
snapshots taken with it. Nodes can enable it independently:

```toml
experimental-enable-write-blob-table = true
```

Or via the environment variable `RESTATE_EXPERIMENTAL_ENABLE_WRITE_BLOB_TABLE=true`.
