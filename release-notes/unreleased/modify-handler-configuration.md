# Release Notes: Change a single handler's configuration

## New Feature

### What Changed
You can now change the configuration of a single handler, not just of a whole service:

- Admin API: `PATCH /services/{service}/handlers/{handler}`
- CLI: `restate services config patch <service> --handler <handler> ...`, or interactively with
  `restate services config edit <service> --handler <handler>`

It accepts the same options as the service-level `PATCH /services/{service}`: `public`,
`idempotency_retention`, `workflow_completion_retention`, `journal_retention`,
`inactivity_timeout` and `abort_timeout`.

### Why This Matters
A value set on a handler in the SDK takes precedence over the service's value, so changing it at
the service level had no effect on that handler. Changing it meant changing the service code and
redeploying. Now you can adjust it from the Admin API or the CLI.

### Impact on Users
- Handler values take precedence over the service values and the server defaults.
- `workflow_completion_retention` can only be set on a workflow's `run` handler, and
  `idempotency_retention` cannot be set on it.
- A handler cannot be made public while its service is private.
- As with the service-level settings, registering a new deployment of the service (or forcing the
  re-registration of an existing one) resets these values to what the service code defines.
- The CLI's `--handler` option requires a Restate server that has the new endpoint.

### Migration Guidance
None. Examples:

```shell
restate services config patch MyService --handler myHandler --inactivity-timeout 5m --abort-timeout 1m
```

```shell
curl -X PATCH localhost:9070/services/MyService/handlers/myHandler \
  -H 'content-type: application/json' \
  -d '{"inactivity_timeout": "5 minutes", "abort_timeout": "1 minute"}'
```
