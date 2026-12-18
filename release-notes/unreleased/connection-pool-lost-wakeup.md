# Release Notes: Fix requests stuck waiting on a busy deployment connection

## Bug Fix

### What Changed

When every HTTP/2 connection to a deployment was busy, a request waiting for a free stream could miss the signal that one became available. That request could then stay stuck instead of going out.

Waiting requests are now reliably woken as soon as a stream frees up.

### Impact on Users

- Affects HTTP/2 deployments under high concurrency since v1.7.0.
- No configuration changes are needed.
