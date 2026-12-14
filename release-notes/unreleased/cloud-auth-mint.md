# Restate Cloud Scoped Access Token Minting

## New Feature

### What Changed

Added the `restate cloud auth mint` command to exchange a Restate Cloud environment API key (via a local Ed25519 proof of possession, without sending the raw key secret over the wire) or an active `restate cloud login` session for a short-lived, scope-attenuated Scoped Access Token.

### Impact on Users

- Customers can mint least-privilege, short-lived tokens in automation or local shells using `--api-key-file` (or `$RESTATE_API_KEY`), `--scope`, and `--duration`, and pass the output as an `Authorization: Bearer <token>` header or together with `$RESTATE_ADMIN_URL` / `$RESTATE_INGRESS_URL` via `$RESTATE_AUTH_TOKEN`.
- Existing authentication workflows remain unchanged.
