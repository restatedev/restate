# Release Notes: Inactivity timeout no longer fires while Restate is slow

## Bug Fix

### What Changed
The inactivity timeout now only counts time in which your service is idle. While Restate is
still storing something your service sent it, such as the result of a `ctx.run` or a call,
the timeout does not run out.

### Why This Matters
Before, if Restate took longer than the inactivity timeout to store such a step, for example
under heavy load, Restate suspended the invocation even though the service was only waiting
for Restate. The invocation then resumed right away and replayed its journal, which cost an
extra request to your service and added load while Restate was already slow. This was most
likely with a short inactivity timeout.

### Impact on Users
- Fewer needless suspensions and replays when Restate is under load.
- An invocation can now stay connected to your service for up to one extra inactivity timeout
  after Restate catches up before it suspends.

### Migration Guidance
None.
