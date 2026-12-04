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
holding a large output, and `sys_blob` lists the blobs. `sys_journal` shows the entry's content
as before, in both query engines; it reads the blob only when a query selects a column derived
from the content, such as `raw`, `name` or `entry_json`. So this query finds the largest
outputs stored separately without reading them:

```sql
SELECT id, index, raw_length FROM sys_journal
WHERE content_blob_id IS NOT NULL
ORDER BY raw_length DESC LIMIT 10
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
