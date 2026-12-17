# Deployment affinity: run calls on the caller's deployment

## New Feature

### What Changed

A service or handler can now declare a deployment affinity for the invocations it calls or sends
to. With it, Restate runs those child invocations on the same deployment as the calling invocation,
instead of on the latest deployment of the called service. There are two policies:

- `PREFERRED`: run the child on the caller's deployment if that deployment serves the called
  handler with a compatible service protocol version. Otherwise, run it on the latest deployment,
  as today.
- `REQUIRED`: run the child only on the caller's deployment. If that deployment doesn't serve the
  called handler, or doesn't support a compatible service protocol version, the child fails right
  away with error `RT0011`, without retrying. A caller waiting for its result receives that
  failure.

With either policy, if the caller's deployment was removed, the child keeps retrying until you
kill it, like an invocation running on a removed deployment.

The affinity applies to direct children only. For grandchildren to stick to the deployment as
well, the called service must declare a deployment affinity too. A handler-level setting overrides
the service-level one, so a handler can also opt out with `NONE`.

Affinity only matters when an invocation starts. Once an invocation is running on a deployment, it
stays on it, as before.

### Why This Matters

When you roll out a new deployment while invocations are in flight, a call made by an invocation
still running on the old deployment would run on the new deployment. If services in the same
deployment rely on each other's code version, deployment affinity keeps the calls of an
invocation within the deployment it runs on.

### Impact on Users

- Nothing changes unless a service declares a deployment affinity. Without it, calls run on the
  latest deployment, as before.
- Declaring it requires an SDK that supports service discovery protocol V7.
- The `restate services config view` command shows the declared affinity, and the admin API
  returns it in the service and handler metadata.
- `sys_invocation` and `sys_invocation_status` have two new columns, `affinity_deployment_id` and
  `affinity_policy`, showing the deployment an invocation tries to run on and its policy.

### Migration Guidance

No action is needed. To use the feature, upgrade to an SDK that supports it and set the deployment
affinity in the service or handler options.
