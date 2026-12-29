# Release Notes: Updating a deployment's HTTP version no longer requires its `uri`

## Bug Fix

### What Changed

`PATCH /deployments/{deployment}` ignored `use_http_11` when the request had no `uri`: it returned a
success without changing the HTTP version. It now changes the HTTP version and keeps the current
`uri`.

### Impact on Users

- Requests that were accepted without applying these fields are now rejected: an invalid `uri` or
  `use_http_11`, and `use_http_11` for a Lambda deployment.
- Setting the `X-Serverless-Authorization` header on a deployment with GCP authentication is now
  rejected also when the request has no `uri`, as it already was when registering the deployment.
- Updates of Lambda deployments work as before.
