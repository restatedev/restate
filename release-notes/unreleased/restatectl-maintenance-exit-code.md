# Release Notes: `restatectl` maintenance commands now exit nonzero when a target fails

## Bug Fix

### What Changed

`restatectl logs trim`, `logs seal`, `logs reconfigure`, `logs find-tail` and
`snapshots create-snapshot` processed every requested target but always exited
with status 0, even when every target failed. Scripts and runbooks checking
the exit status could not tell a failed bulk maintenance operation from a
successful one — for example, proceeding with an upgrade believing snapshots
had been created when none were.

These commands still process every requested target and report each failure,
but now return a nonzero exit status if any target failed, naming the failed
log or partition ids.

### Impact on Users

- Affects operator scripts that drive these commands in a loop and check `$?`;
  a partial or complete failure is now visible in the exit status.
- No configuration changes are needed.
