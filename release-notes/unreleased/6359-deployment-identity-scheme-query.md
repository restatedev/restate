### Deployment registration now treats scheme and query as part of HTTP deployment identity

Previously, registering an HTTP deployment at the same host and path as an existing one would be reported as `Unchanged` even when the URI scheme (`http://` vs `https://`) or the query string differed. Rotating a credential carried in a query parameter, or switching a deployment between plaintext and TLS, could therefore silently keep the previous address and tokens in effect.

Deployment identity now also compares the scheme and query of the registered URI (scheme comparison is case-insensitive). Re-registering the same host and path with a different scheme or query is now recognised as a new deployment, so credential rotations and plaintext-to-TLS upgrades take effect as users expect.
