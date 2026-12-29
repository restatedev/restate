# Release Notes: Protect the server from deeply nested messages

## Bug Fix / Behavioral Change

### What Changed

- **Crash fix:** A small, specially crafted request with deeply nested content could crash `restate-server`. This affected the ingestion API on the ingress port, which is enabled by default since v1.8.0, and the node-to-node port in all supported versions. Such requests are now rejected.
- **Crash fix:** A node no longer shuts down when it fails to decode a message received on the node-to-node port. It rejects the message and logs a warning.
- **Lower nesting limit for awaited futures:** The default of `worker.invoker.max-awaited-future-depth` is now `100` instead of `1000`. Values higher than `1000` are now treated as `1000`.

### Impact on Users

- We recommend upgrading, in particular if untrusted clients can reach the ingress port or the node-to-node port.
- Each combinator (`all`, `race`, etc.) and each `map` on a future adds one level of nesting. Typical handlers use only a few levels and are not affected.
- An invocation awaiting on a future nested more than 100 levels deep is now paused with error `RT0025`. This usually comes from wrapping the same future in a loop, for example `p = race([p, next])`.
- Invocations that are already suspended on a deeper future are still loaded after the upgrade. They are paused if they await on such a future again.

### Migration Guidance

If your handlers need more than 100 levels, raise the limit before upgrading:

```toml
[worker.invoker]
max-awaited-future-depth = 1000
```

If you can't upgrade right away, disable the ingestion API if you don't use it, and make sure that only Restate nodes and operators can reach the node-to-node port:

```toml
[ingress.ingestion-api]
disable = true
```
