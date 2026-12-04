# Release Notes for Issue #6181: Post-quantum (ML-DSA-65) request identity

## New Feature

### What Changed
Restate can sign the requests it sends to services with an ML-DSA-65 (FIPS 204) key, configured
with the new `request-identity-ml-dsa-private-key-pem-file` option. Requests then carry a token in
the `x-restate-jwt-v2` header, and Restate logs the matching `publickeyv2_...` public key on
startup.

### Why This Matters
Request identity keys are long-lived. ML-DSA-65 is designed to resist a future quantum computer
that could derive an Ed25519 private key from its public key.

### Impact on Users
- Nothing changes unless you set the new option.
- With both keys configured, requests carry both tokens, and SDKs configured with a
  `publickeyv1_...` key keep working. The extra token adds about 5 KB of request headers.
- With only the ML-DSA-65 key, requests carry only the v2 token, which SDKs must support.

### Migration Guidance
Generate a key with `openssl genpkey -algorithm ML-DSA-65 -out ml-dsa.pem` (OpenSSL 3.5 or later)
and configure it beside the existing key:

```toml
[worker.invoker]
request-identity-private-key-pem-file = "/var/secrets/key.pem"
request-identity-ml-dsa-private-key-pem-file = "/var/secrets/ml-dsa.pem"
```

Remove the Ed25519 key only once every service verifies the `publickeyv2_...` key.

### Related Issues
- Issue #6181: Post-quantum request identity
