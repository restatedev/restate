# Deployment version ids: test a deployment before making it the latest, and roll back

## New Feature

### What Changed

A deployment can now have a version id, chosen when you register it, e.g.
`restate deployments register http://greeter-v2:9080 --version-id greeter-v2`. With version ids
you can:

- **Register a deployment without making it the latest** with `--no-latest`: new invocations keep
  going to the current latest deployment of its services. A service that no other deployment
  serves is still callable on it.
- **Send requests to a specific deployment** with the `x-restate-deployment-version: <version id>`
  header on HTTP ingress requests, e.g. to test a deployment registered with `--no-latest`. The
  request runs on that deployment, and may call handlers that only that deployment serves.
  Requests with an unknown version id, or for a handler the deployment doesn't serve, fail with
  `404`. Only the invocation started by the request runs on that deployment: the calls it makes go
  to the latest deployment, unless they are made with a deployment affinity.
- **Make a deployment the latest** with `restate deployments promote <version id>`, or
  `POST /deployments/{deployment}/promote` in the admin API. Promote an older deployment to roll
  back to it. In-flight invocations stay on the deployment they started on, as before.
- **Use the version id instead of the deployment id** in `restate deployments describe`,
  `remove` and `promote`, and in the admin API's `/deployments/{deployment}` routes.
  `restate deployments list` shows a `version_id` column.

A version id has 1 to 100 characters: letters, digits, `.`, `_` and `-`, with at least one letter
or digit, so it can be used in URLs as is. It can't start with `dp_`, which deployment ids start
with. It must be unique: registering a version id that another deployment has fails, even with
`--force`; remove the other deployment first to reuse it. Registering an already registered
endpoint with a different version id fails unless you use `--force`, which also changes its version
id.

### Why This Matters

Until now, registering a deployment made it the latest right away, and the only way back to the
previous code was to register it again. Version ids let you roll out a deployment in steps:
register it, try it with real requests, make it the latest, and roll back if something goes wrong.

### Impact on Users

- Registering a deployment without `--no-latest` still makes it the latest for its services.
- The `restate` CLI refuses `--version-id`, `--no-latest` and `promote` against servers that don't
  support them (admin API older than v6).

### Migration Guidance

No action is needed. When upgrading a cluster, don't use `--no-latest` or
`restate deployments promote` until all nodes run the new version: older nodes ignore them, and
would send new invocations to a different deployment than the upgraded nodes.
