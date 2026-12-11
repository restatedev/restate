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
ingress/admin TLS without duplicating them. Note that standard HTTPS clients validate the server
certificate's DNS/IP SANs against the advertised host, so an inherited certificate must carry the
appropriate DNS/IP SANs (not only a SPIFFE URI SAN).

`require-client-auth`, `allowed-subject-names`, and `ca-files` are never inherited from `[tls]`,
so fabric node certificates cannot silently authenticate as ingress or admin API clients. When
enabling `require-client-auth = true` on ingress or admin, configure both `ca-files` and
`allowed-subject-names` explicitly on that listener.

`[tls]` with `mode = "off"` can be used purely as a shared certificate source for `[ingress.tls]`
and `[admin.tls]`; fabric traffic stays plaintext in that case. Existing `[tls]`-only deployments
are unaffected: ingress and admin stay plaintext and continue advertising `http://` until their
own TLS section is enabled.

### Zero-downtime rollout

As with fabric TLS, each listener moves through `off` → `allow` → `prefer` → `require`:

- `allow` loads certificates and accepts both TLS and plaintext, but still advertises `http://`.
- `prefer` accepts both and advertises `https://`.
- `require` accepts only TLS and rejects plaintext connections.

`mode` is read at node startup, so each rollout step is a rolling restart. `allow` and `prefer`
do not prevent an active downgrade, so confirm that no plaintext traffic remains before moving to
`require`: check that both `restate_tls_connections_active{listener=~"fabric|ingress|admin",transport="plaintext"}`
is `0` (no established long-lived plaintext connections remain) and
`restate_tls_connections_total{listener=~"fabric|ingress|admin",transport="plaintext"}` is no longer
increasing.

### Security

TLS uses the same post-quantum-first key exchange policy as fabric TLS (preferring hybrid ML-KEM
such as `X25519MLKEM768` where the peer supports it, with pure `MLKEM1024` and classical ECDHE
fallbacks). Operators can restrict listeners to TLS 1.3 only via `min-version = "1.3"` (default
`"1.2"`): setting `min-version` on `[tls]` applies to fabric and is inherited by `[ingress.tls]`
and `[admin.tls]` unless overridden per listener.

For outbound HTTPS calls to HTTP deployments and service discovery, `[worker.invoker]` now
supports `tls-ca-files` (additional PEM-encoded trusted CA bundles), `tls-use-system-roots`
(default `true`; set `false` together with `tls-ca-files` to override OS roots completely), and
`tls-min-version` (`"1.2"` or `"1.3"`, default `"1.2"`).

Certificates are reloaded from disk every 60 seconds by default. This also changes the default
`refresh-interval` of the existing `[tls]` section from `1h` to `1m`; set it explicitly on `[tls]`
(and on `[ingress.tls]` / `[admin.tls]` if desired, as `refresh-interval` is not inherited) to
keep the old interval.

Prometheus metrics report loaded certificate expiry, active connections, and connection transport
for each listener under the `listener` label.

Unix domain sockets remain plaintext even when a listener is in `require` mode. When
`require-client-auth = true`, Kubernetes HTTP probes and Prometheus scrapes must present a client
certificate that matches `allowed-subject-names`; otherwise they will be rejected.

### Migration Guidance

To serve ingress over TLS with the fabric certificate, and keep the old one-hour reload interval:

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
