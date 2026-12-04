# Retrying an invocation with large journal entries no longer hangs

## Bug Fix

### What Changed

An attempt that replays a journal with several large entries no longer stops partway through.

### Why This Matters

Such an attempt could stop sending the journal to the deployment and wait forever, without an error
and without its inactivity or abort timeout firing. It happened when an entry was larger than the
memory left in the invocation's budget after earlier large entries, even though the entry was within
`worker.invoker.per-invocation-memory-limit`. The invocation stayed `running`, and every new
attempt, including after a leader change, stopped at the same entry.

### Impact on Users

Invocations stuck this way recover on their next attempt after upgrading.

### Migration Guidance

None.
