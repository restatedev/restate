# Release Notes: `min` and `max` of the same column return the right `min`

## Bug Fix

### What Changed

A query that asks for both `min(x)` and `max(x)` of the same column, and nothing
else, could return a `min` that was too large. It gave no error, and running it
again could give a different answer. It happened most on columns that are empty
(`NULL`) in most rows, such as `scheduled_at`:

```sql
SELECT min(scheduled_at), max(scheduled_at) FROM sys_invocation_status;
```

`max` was always correct, and adding a third aggregate avoided the problem. The
cause was in Apache DataFusion, which Restate's SQL engine uses, and is fixed in
the DataFusion version this release upgrades to.

### Impact on Users

Such queries, through `restate sql` or the admin API's `/query` endpoint, now
return the right `min`. If a dashboard, report or script relied on them, its
earlier results may have been wrong.

### Related Issues

- #5214: `SELECT min(x), max(x)` over an introspection table returns a wrong `min`
