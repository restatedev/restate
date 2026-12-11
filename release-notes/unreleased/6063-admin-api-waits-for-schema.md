# Release Notes for Issue #6063: Admin API returns 503 until the schema is loaded

## Bug Fix / Behavioral Change

### What Changed
A restarting node no longer answers schema reads from an empty catalog before it has loaded a valid
schema (the registered deployments and services). Until then:

- Schema-backed Admin API routes (deployments, services, handlers, subscriptions, Kafka clusters,
  serdes) answer `503 Service Unavailable` with `Retry-After: 1`.
- SQL queries reading `sys_deployment` or `sys_service` answer `503 Service Unavailable` (with
  `Retry-After: 1`) on `/query` and `Unavailable` on `restatectl sql`.
- `/health`, `/version`, `/openapi`, non-schema Admin API routes (invocations, virtual queues,
  limiter rules), and SQL queries on all other tables (e.g. `cluster.*`, `sys_invocation*`) keep
  answering.
- On existing clusters upgraded from older versions that never registered a deployment, the admin
  role backfills an initial empty schema in the background so `schema.valid()` becomes true without
  blocking node start-up.

### Why This Matters
Before this change, a restarting node briefly answered as if no deployments were registered (for
example, `SELECT * FROM sys_deployment` returned no rows and `GET /deployments` returned an empty
list). Tools that act on these answers, such as a Kubernetes operator that removes deployments it no
longer sees, could remove deployments that were still in use.

### Impact on Users
- Clients that call schema-backed Admin API routes or query `sys_deployment` / `sys_service` right
  after a node starts can get a `503` / `Unavailable`. Retry the request.
- `/health` keeps answering, so readiness probes do not change.
- Non-schema admin operations and `restatectl` commands remain available even if the metadata store
  is unreachable.

### Related Issues
- Issue #6063: Admin API answers `/query` with an empty `sys_deployment` while a restarting node is
  still loading its schema
