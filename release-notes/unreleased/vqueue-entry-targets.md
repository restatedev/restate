# Vqueue entries show their service, handler and scope

## New Feature

### What Changed

`sys_vqueues` and `sys_vqueue_entry_status` have three new columns, in both query engines:

| Column                | Invocation                        | State mutation                                   |
|-----------------------|-----------------------------------|--------------------------------------------------|
| `target_service_name` | the invoked service               | the service of the virtual object it changes     |
| `target_handler_name` | the invoked handler               | NULL                                             |
| `scope`               | its scope, NULL when unscoped     | the virtual object's scope, NULL when unscoped   |

They show the same values as the columns of the same name in `sys_invocation_status`.

### Why This Matters

Queries can select and filter vqueue entries by service, handler or scope without joining
`sys_invocation_status`. With `experimental-enable-indexes` and query engine V2, a page of one
service's entries, such as

```sql
SELECT entry_id FROM sys_vqueues
WHERE target_service_name = 'Utils' AND stage = 'inbox'
ORDER BY created_at DESC NULLS LAST LIMIT 250
```

reads only that service's entries instead of every entry of every partition. With query engine
V2, a filter on `scope` reads only the partition that holds that scope's entries.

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
