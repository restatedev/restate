# Vqueue entries show their target and how they were invoked

## New Feature

### What Changed

`sys_vqueues` and `sys_vqueue_entry_status` have six new columns, in both query engines:

| Column                    | Invocation                                     | State mutation                                   |
|---------------------------|------------------------------------------------|--------------------------------------------------|
| `target_service_name`     | the invoked service                            | the service of the virtual object it changes     |
| `target_handler_name`     | the invoked handler                            | NULL                                             |
| `scope`                   | its scope, NULL when unscoped                  | the virtual object's scope, NULL when unscoped   |
| `target_service_key`      | the virtual object's key or the workflow ID, NULL for a service | the virtual object's key    |
| `invoked_by_service_name` | the service that called it, NULL if it wasn't called by a service | NULL                      |
| `limit_key`               | its limit key, NULL without one                | NULL                                             |

They show the same values as the columns of the same name in `sys_invocation_status`.

### Why This Matters

Queries can select and filter vqueue entries by service, handler, scope, object key, caller or
limit key without joining `sys_invocation_status`. With `experimental-enable-indexes` and query
engine V2, a page of one service's entries, such as

```sql
SELECT entry_id FROM sys_vqueues
WHERE target_service_name = 'Utils' AND stage = 'inbox'
ORDER BY created_at DESC NULLS LAST LIMIT 250
```

reads only that service's entries instead of every entry of every partition. With query engine
V2, a filter on `scope` reads only the partition that holds that scope's entries, and so does
`scope IS NULL` with a `target_service_key`. Pages of the newest invocations that filter on
`target_service_key`, `invoked_by_service_name` or `limit_key`, such as

```sql
SELECT id FROM sys_invocation_status
WHERE invoked_by_service_name = 'Edge'
ORDER BY created_at DESC LIMIT 500
```

are answered from the index alone, without reading each invocation.

### Impact on Users

- The columns come last. Queries that select columns by name are unaffected; tools that read
  `SELECT *` results by position need to account for them.
- Queries that don't select or filter on the new columns cost the same as before. Queries that
  do, `SELECT *` included, look up each entry's target: in the entry indexes once
  `experimental-enable-indexes` has built them, otherwise in each invocation's status. So
  `SELECT *` over many entries is slower than before; select only the columns you need.
- During a rolling upgrade, a query that selects one of the new columns, `SELECT *` included, can
  fail on partitions served by nodes that still run an older version. Select the other columns
  until every node is upgraded.
