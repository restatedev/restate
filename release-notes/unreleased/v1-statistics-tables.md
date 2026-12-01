# Statistics tables in the default query engine

## New Feature

### What Changed

The default (V1) query engine can now serve `sys_service_stats`,
`sys_deployment_stats`, `sys_virtual_object_stats` and `sys_scope_stats`, with
the same columns and sums as the experimental V2 engine. They show current
entry counts per service, deployment, virtual object and scope, by stage and
status, including completed entries until they're deleted. Service, deployment
and scope counts are summed over all partitions.

Both engines show the tables only with `experimental-enable-indexes` on the
nodes that run queries. This is off by default. Their queries fail until the
statistics are complete on every partition.

### Why This Matters

You can query statistics without switching to the V2 engine.

### Impact on Users

- The tables appear only with `experimental-enable-indexes` on the nodes that
  run queries. New query sessions see a change; sessions already open keep
  their tables.
- The statistics are built by the same option on workers. Queries succeed once
  they're complete on every partition (status `complete` in
  `restate.cluster.registry`).
- A query fails if any partition it reads has missing or incomplete
  statistics. `sys_service_stats`, `sys_deployment_stats` and `sys_scope_stats`
  fail before they return any row, also with a `LIMIT`, so they never return a
  partial total.
  `sys_virtual_object_stats` returns each partition's rows as they are read, so
  a query of it can return some rows and then fail.
- Query the tables only after upgrading all nodes. An older node can't serve
  them, and queries that need it fail.
