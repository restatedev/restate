# Release Notes for Issue #6161: `/query` answers bad SQL with `400 Bad Request`

## Bug Fix

### What Changed

A SQL query that Restate cannot accept because of a mistake in the query itself is now answered with
`400 Bad Request`. Previously some of these queries were answered `500 Internal Server Error`, which
made a client mistake look like a server fault.

The queries affected are common mistakes:

```sql
SELECT * FROM no_such_table;      -- unknown table
SELECT nope FROM sys_invocation;  -- unknown column
SELECT no_such_fn(1);             -- unknown function
SELECT * FROM sys_vqueues LIMIT -1;
```

The same mistakes were already answered `400` in some positions and `500` in others, for example an
unknown column in an `ORDER BY` clause was `400` while the same unknown column in the `SELECT` list
was `500`.

### Why This Matters

`400` and `500` mean different things to callers. A `500` says "Restate is broken", so tools that
retry on server errors, alert on the error rate, or report a bug on a `500` were all misled by what
was simply a typo in a query.

### Impact on Users

- Tools that inspect the status code of `/query`, such as `restate sql`, now see a client error for
  client mistakes. `restate sql` reports these as a query error rather than a server error.
- Queries that fail for reasons outside the query itself are unchanged and still answer `500`.
- No action is needed.

### Related Issues

- Issue #6161: Admin `/query` answers 500 for client-side SQL errors it intends to answer 400
