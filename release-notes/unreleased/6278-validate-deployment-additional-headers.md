# Reject reserved headers in deployment `additional_headers`

## Bug Fix / Behavioral Change

### What Changed

- `POST /deployments` and `PATCH /deployments/{id}` now return HTTP `400` when `additional_headers` contains a server-managed header: `content-type`, `accept`, `accept-encoding`, `content-encoding`, `traceparent`, `tracestate`, `x-restate-invocation-id`, `x-restate-service-key`, `x-restate-serdes-protocol`, `x-restate-signature-scheme`, `x-restate-jwt-v1`, `x-restate-cluster-name`, any header in `worker.invoker.service-client.additional-request-headers`, or any `x-restate-*` header not listed in `admin.deployment-routing-headers`.
- Outgoing invocation, discovery, serdes, request-identity signing, and node-level `additional-request-headers` now overwrite or keep precedence over deployment `additional_headers` instead of appending duplicate values.

### Why This Matters

Restate merged server-managed headers and deployment `additional_headers` with `HeaderMap::extend`, which appends duplicate values. On HTTP, this emitted duplicate protocol headers and placed deployment values ahead of signing and cluster headers, breaking request-identity verification. On AWS Lambda, single-value header serialization only sends the first value per key, so a colliding deployment header silently dropped `x-restate-signature-scheme`, `x-restate-jwt-v1`, or `x-restate-cluster-name`.

### Impact on Users

- New registrations and patches that pass a reserved header in `additional_headers` fail with HTTP `400`.
- Existing persisted deployments keep working without duplicate or dropped server-managed headers, and `PATCH /deployments/{id}` requests that omit `additional_headers` are not blocked.
- Headers listed in `admin.deployment-routing-headers` remain accepted unless they match one of the explicitly reserved server headers.

### Migration Guidance

Remove any reserved server-managed header from deployment `additional_headers` before registering or updating deployments.

### Related Issues

- Issue #6278
