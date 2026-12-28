# Release Notes: Change the server configuration at runtime

## New Feature

### What Changed
You can now override configuration options of running nodes without restarting them, using
the new `restatectl nodes overrides` commands:

```shell
restatectl nodes overrides set worker.invoker.inactivity-timeout=10m worker.invoker.abort-timeout=1m
restatectl nodes overrides show
restatectl nodes overrides unset worker.invoker.abort-timeout
restatectl nodes overrides reset
```

By default, the commands apply to all nodes of the cluster. Use `--nodes` to pick specific
nodes, e.g. `--nodes N1,N3`. With `--single-address`, they apply only to the node at that
address. The commands that change overrides ask for confirmation; pass
`--yes` to skip it.

Keys follow the structure of the configuration file, joined by dots. Values use the same
syntax as `RESTATE_*` environment variables, so `worker.invoker.inactivity-timeout=10m` here
means the same as `RESTATE_WORKER__INVOKER__INACTIVITY_TIMEOUT=10m`. The overrides take
precedence over the configuration file, environment variables and command line options. Each
node checks its resulting configuration and rejects the change if it's invalid.

### Why This Matters
During an incident or a performance investigation, you can try out a different setting on some
or all nodes right away, without editing configuration files or restarting nodes, and revert it
just as quickly.

### Impact on Users
- Overrides are kept in memory and are lost when a node restarts. To keep a change, also add
  it to the configuration file.
- Only options that support live reloading take effect, such as the invoker timeouts under
  `worker.invoker`, which apply to new invocation attempts. Overriding other options, such as
  `log-filter` or bind addresses, has no effect, since the override is gone once the node
  restarts.
- Keys aren't checked against the configuration: a misspelled key is accepted and has no
  effect.
- Each node applies the change on its own. If some nodes reject it, `restatectl` reports which
  ones; the nodes that accepted it keep the new overrides.
- Nodes running an older Restate version don't support overrides. During a rolling upgrade,
  `restatectl` reports them as failed.
- Anyone who can reach a node's fabric port, the port `restatectl` connects to, can change its
  overrides. Restrict access to that port as you would for the other `restatectl` operations.
