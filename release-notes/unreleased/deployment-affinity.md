# Deployment affinity: run calls on the caller's deployment

## New Feature

### What Changed

A call or a send can now request a deployment affinity. With it, Restate runs the called invocation
on the same deployment as the calling invocation, instead of on the latest deployment of the called
service. You choose it per call or send in the SDK, with one of these values:

- `NONE` (default): run the called invocation on the latest deployment of its service, as today.
- `PREFERRED`: run it on the caller's deployment if that deployment serves the called handler with
  a compatible service protocol version. Otherwise, run it on the latest deployment.
- `REQUIRED`: run it only on the caller's deployment. If that deployment doesn't serve the called
  handler, the call or send itself is rejected with error `RT0018`, and the caller's attempt is
  retried like for any other unknown handler. If that deployment doesn't support a compatible
  service protocol version, the called invocation fails right away with error `RT0011`, without
  retrying. A caller waiting for its result receives that failure.

With `PREFERRED` or `REQUIRED`, the call or send is checked against the called service as the
caller's deployment defines it (for example whether a handler is shared or exclusive), so it
matches the deployment that runs it.

With `PREFERRED` or `REQUIRED`, if the caller's deployment was removed, the called invocation keeps
retrying until you kill it, like an invocation running on a removed deployment.

The affinity applies to that call or send only. For the invocations the called handler makes in
turn to stick to the deployment as well, it must request a deployment affinity on those calls too.

Affinity only matters when an invocation starts. Once an invocation is running on a deployment, it
stays on it, as before.

### Why This Matters

When you roll out a new deployment while invocations are in flight, a call made by an invocation
still running on the old deployment would run on the new deployment. If services in the same
deployment rely on each other's code version, deployment affinity keeps those calls within the
deployment the caller runs on.

### Impact on Users

- Nothing changes unless a call or send requests a deployment affinity.
- It requires an SDK that supports service protocol V9, which is experimental: enable it with
  `experimental-enable-protocol-next`.
- `sys_invocation` and `sys_invocation_status` have two new columns, `affinity_deployment_id` and
  `affinity_policy`, showing the deployment an invocation tries to run on and its policy.
- `sys_vqueues` and `sys_vqueue_entry_status` have a new column, `affinity_deployment`, showing the
  deployment that an invocation not pinned to one yet asked to run on. Once it is pinned, only
  `deployment` is set. During a rolling upgrade, queries that read the new column, including
  `SELECT *`, can fail until all nodes are upgraded.

### Migration Guidance

No action is needed. To use the feature, set `experimental-enable-protocol-next = true` once all
nodes run this version, upgrade to an SDK that supports it, and set the deployment affinity in the
call or send options.
