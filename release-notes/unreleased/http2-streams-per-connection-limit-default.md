# Release Notes: Lower default for HTTP/2 streams per connection

## Behavioral Change

### What Changed
The default of `http2-streams-per-connection-limit` has been lowered from `128` to `8`. This
option caps how many invocations Restate runs at the same time over a single HTTP/2 connection to
a service deployment. When all connections to a deployment are busy, Restate opens another one.

### Why This Matters
Behind an L4 load balancer, such as a Kubernetes `ClusterIP` service, all invocations sent over one
connection go to the same pod. With up to 128 invocations per connection, a few connections could
carry all of the load and keep most pods idle. With at most 8 invocations per connection, Restate
opens more connections under the same load, and the load balancer spreads them across more pods.

### Impact on Users
- Existing and new deployments use the new default after upgrading, unless the option is set
  explicitly.
- Under load, Restate opens more connections to each deployment: at least one per 8 concurrent
  invocations instead of one per 128. The number of concurrent invocations Restate can run is not
  reduced.
- If your deployment, a proxy in front of it, or a firewall limits the number of connections per
  client, check that the limit comfortably exceeds your peak number of concurrent invocations
  divided by 8.

### Migration Guidance
None required for most deployments. To keep the previous behavior, for example when you are not
behind an L4 load balancer and prefer fewer connections:

```toml
[worker.invoker]
http2-streams-per-connection-limit = 128
```
