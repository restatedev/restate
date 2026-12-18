# New option for the experimental service protocol versions

## New Feature

### What Changed

The new `experimental-enable-protocol-next` option enables all the experimental service protocol
versions, currently V8 and V9:

- V8 lets SDKs read state without recording the read in the journal.
- V9 lets calls and sends request a deployment affinity.

`experimental-enable-protocol-v8` is deprecated. It keeps working as before and only enables V8.

### Impact on Users

None if you keep your configuration: `experimental-enable-protocol-v8` behaves as before. Setting
both options is allowed.

Once an invocation runs on V9, you cannot roll back to a Restate version that doesn't support it.

### Migration Guidance

To use V9, set `experimental-enable-protocol-next = true` once all nodes run this version, and
remove `experimental-enable-protocol-v8`.
