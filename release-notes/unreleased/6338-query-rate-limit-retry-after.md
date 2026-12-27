# Release Notes for Issue #6338: Show how long to wait when SQL queries are rate limited

## Bug Fix

### What Changed

- When the server rejects a query because of `admin.query-engine.rate-limiting`, the `restate` CLI
  now says how long to wait, also with `--json`:

  ```
  Rate limited (429 Too Many Requests at 'http://localhost:9070/query', retry after 59s)
  ```

- The Admin API's OpenAPI document now lists the `429` response of `POST /query` and its
  `Retry-After` header.

### Why This Matters

The server already sent the delay, but the CLI didn't show it, and clients generated from the
OpenAPI document didn't know about the `429` response.

### Impact on Users

- `POST /query` itself behaves as before.
- The CLI's exit code for rate limited queries is still `1`.
- Regenerate your Admin API client if you want it to handle the `429` response.

### Migration Guidance

None.

### Related Issues

- Issue #6338: `POST /query` OpenAPI spec omits `429 Too Many Requests` and `Retry-After`
