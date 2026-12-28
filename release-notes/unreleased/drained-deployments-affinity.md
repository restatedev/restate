# Release Notes: Deployments needed by deployment affinity no longer show as drained

## Bug Fix

### What Changed

`restate` commands that show whether a deployment is drained now also count invocations that haven't
started yet and have a deployment affinity to it, for example delayed calls and calls queued behind
others. Before, only invocations that had already started on the deployment counted.

This applies to `deployments list --extra`, `deployments describe --extra`, `deployments remove` and
`services describe`.

### Why This Matters

A deployment could show as `Drained`, and `deployments remove` would remove it without `--force`,
while invocations were still waiting to run on it. Those invocations would then keep retrying until
killed.

### Impact on Users

- Deployments with such invocations now show as `Draining`, with a higher number of active
  invocations, and `deployments remove` refuses to remove them without `--force`.
- Nothing changes for invocations without a deployment affinity, or with servers that don't support
  it.

- While a cluster is being upgraded from a version without deployment affinity, these commands can
  fail with an error until all nodes run the new version.

### Migration Guidance

No action is needed. If one of these commands fails during a rolling upgrade, run it again once all
nodes are upgraded.
