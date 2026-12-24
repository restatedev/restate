# TLS termination for the ingress and admin listeners

## New Feature

### What Changed

The ingress (`:8080`) and admin (`:9070`) HTTP listeners can now terminate TLS, with optional
mutual TLS (mTLS), using the new `[ingress.tls]` and `[admin.tls]` sections:

```toml
[ingress.tls]
mode = "require"

[admin.tls]
mode = "require"
```

Both listeners inherit `cert-file` and `key-file` from the existing `[tls]` section when they are
not set on the listener itself, so a deployment that already has fabric certificates can enable
ingress/admin TLS without duplicating them. `ca-files` is inherited from `[tls]` when
`require-client-auth = true` and the listener's own `ca-files` is empty. `require-client-auth` and
`allowed-subject-names` are never inherited from `[tls]`.

`[tls]` with `mode = "off"` can be used purely as a shared certificate source for `[ingress.tls]`
and `[admin.tls]`; fabric traffic stays plaintext in that case. Existing `[tls]`-only deployments
are unaffected: ingress and admin stay plaintext and continue advertising `http://` until their
own TLS section is enabled.

### Zero-downtime rollout

As with fabric TLS, each listener moves through `off` → `allow` → `prefer` → `require`:

- `allow` loads certificates and accepts both TLS and plaintext, but still advertises `http://`.
- `prefer` accepts both and advertises `https://`.
- `require` accepts only TLS and rejects plaintext connections.

`allow` and `prefer` do not prevent an active downgrade, so confirm that plaintext traffic has
stopped before moving to `require`. The Prometheus counter
`restate_tls_connections_total{listener=~"fabric|ingress|admin",transport="plaintext"}` is the gate:
once it stops increasing for the traffic you expect, switch to `require`.

### Security

TLS uses the same post-quantum hybrid key exchange policy as fabric TLS (`X25519MLKEM768` where the
peer supports it). Certificates are reloaded from disk every 60 seconds by default. This also
changes the default `refresh-interval` of the existing `[tls]` section from `1h` to `1m`; set it
explicitly to keep the old interval.

Prometheus metrics report loaded certificate expiry and connection transport for each listener
under the `listener` label.

Unix domain sockets remain plaintext even when a listener is in `require` mode. When
`require-client-auth = true`, Kubernetes HTTP probes and Prometheus scrapes must present a client
certificate that matches `allowed-subject-names`; otherwise they will be rejected.

### Migration Guidance

To serve ingress over TLS with the fabric certificate while keeping the old one-hour reload
interval on both listeners (note that `refresh-interval` is configured per listener and is not
inherited from `[tls]`):

```toml
[tls]
mode = "require"
cert-file = "/etc/restate/tls/server.crt"
key-file = "/etc/restate/tls/server.key"
ca-files = ["/etc/restate/tls/ca.crt"]
refresh-interval = "1h"

[ingress.tls]
mode = "require"
refresh-interval = "1h"
```

Update clients, load balancers, Kubernetes probes and Prometheus scrape configurations to use
`https://` (and a client certificate when mTLS is required) before setting `mode = "require"`.
