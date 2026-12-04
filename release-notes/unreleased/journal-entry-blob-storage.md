# Release Notes: Store large invocation outputs separately (experimental)

## New Feature

### What Changed

A new experimental option stores large invocation outputs (the journal's `Command: Output` entry)
separately from the journal. Small outputs, up to about 40 bytes, and all other journal entries
stay embedded, as storing them separately would cost more than it saves.

### Why This Matters

Large outputs no longer bloat the journal, which is scanned in full far more often than the
output itself is needed.

### Impact on Users

Without the option, outputs stay in the journal: the new `sys_journal` column `content_blob_id`
is always NULL, and the new `sys_blob` table is empty. With it, `content_blob_id` names the blob
holding a large output, and `sys_blob` lists the blobs. The default query engine shows the entry's
content as before. The experimental query engine V2 leaves the entry's `raw`, `name` and JSON
columns NULL; a join reads its blob's `content` instead, the same bytes as `raw`:

```sql
SELECT j.index, b.content
FROM sys_journal j JOIN sys_blob b ON b.id = j.content_blob_id
WHERE j.id = 'inv_...'
```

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
