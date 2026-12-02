# Release Notes: Automatic token refresh for Restate Cloud

## New Feature

### What Changed
`restate cloud login` now stores a WorkOS refresh token alongside the access token in the CLI
configuration file. CLI commands targeting Restate Cloud automatically exchange the stored refresh
token for a new access token when the current access token is expired or within two minutes of
expiring.

`restate config view` redacts `refresh_token` alongside `access_token` and `bearer_token`.

### Why This Matters
Keeps Restate Cloud CLI workflows working seamlessly across short-lived WorkOS access tokens without
requiring repeated `restate cloud login` prompts.

### Impact on Users
- Existing logins continue working until the current access token expires; run `restate cloud login`
  once after upgrading to store a refresh token.
- Profiles using an explicit `bearer_token` or `$RESTATE_AUTH_TOKEN` are unaffected.
