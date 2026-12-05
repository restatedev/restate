# Remove obsolete, deprecated configuration options

## Deprecation Cleanup

### What Changed

Five configuration options that were already deprecated and had no effect have been removed:

| Option | Deprecated in | Use instead |
| --- | --- | --- |
| `networking.http2-adaptive-window` | v1.8.0 | `networking.data-stream-window-size` |
| `log-server.incoming-network-queue-length` | unversioned | nothing; memory-based flow control is automatic |
| `bifrost.replicated-loglet.sequencer-retry-policy` | v1.7.0 | `bifrost.replicated-loglet.rpc-timeout` |
| `bifrost.replicated-loglet.log-server-retry-policy` | v1.7.0 | `bifrost.replicated-loglet.rpc-timeout` |
| `bifrost.replicated-loglet.log-server-rpc-timeout` | v1.7.0 | `bifrost.replicated-loglet.rpc-timeout` |

### Why This Matters

Nothing changes at runtime: Restate stopped reading these options when they were deprecated, and a
configuration that sets them loads and runs exactly as before. They are removed so that the
configuration surface only advertises options that do something.

### Impact on Users

- Whether or not your configuration still sets them, your node behaves the same after upgrading.
  The options stay accepted but ignored, as they already were.
- The options no longer appear in the generated configuration schema, so editors and other
  schema-driven tooling stop suggesting them.

### Migration Guidance

Delete them from your configuration whenever convenient. A node running v1.7.0 or later never
acted on them, so this is cosmetic rather than urgent.

### Related Issues

- v1.7.0 release notes: `sequencer_retry_policy` and `log_server_retry_policy` are ignored if present
- v1.8.0 release notes: `networking.http2-adaptive-window` "is deprecated and has no effect"
